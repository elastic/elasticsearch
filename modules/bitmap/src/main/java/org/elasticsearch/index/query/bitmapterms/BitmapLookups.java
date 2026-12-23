/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query.bitmapterms;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThrottledTaskRunner;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.http.HttpTransportSettings;
import org.elasticsearch.indices.TermsLookup;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * The {@code bitmap_terms} lookups of one request, kept in its rewrite context so that every rewrite round sees them: a search rewrites
 * its parts in turn, such as a retriever and then the aggregations, and registers and runs the async actions of each round separately.
 * <p>
 * <b>One bitmap per lookup.</b> Every fetched bitmap is kept for the rest of the request, so a lookup used in several rounds is read
 * once, and all its clauses use the same bitmap even if the lookup document changes in the meantime.
 * <p>
 * <b>A limit on the bitmaps.</b> A lookup is rewritten on the coordinating node into an inline {@code value}, and each clause carries
 * its own copy of the bitmap in the shard requests that the coordinating node serializes, which no circuit breaker charges. Without a
 * limit, a request of a few hundred bytes that refers to a large bitmap from many clauses, or to many large bitmaps, would make the
 * coordinating node hold, and then send, many times its heap. The limit is {@code http.max_content_length}: with lookups, a request
 * can carry no more bitmap bytes than it could have carried inline. Every clause is charged the full size of its bitmap, including
 * clauses that share a fetch, as soon as the bitmap is available.
 * <p>
 * <b>One fetch at a time.</b> Fetches run one after another, and none starts once the request has failed, whether over the limit or
 * because a fetch failed. The coordinating node therefore holds at most the limit plus the one bitmap being fetched, and stops
 * sending requests for a search that has already failed.
 */
final class BitmapLookups {

    /** Fetches of a request that may run at the same time; each may bring in a bitmap that is not yet charged. */
    private static final int MAX_CONCURRENT_FETCHES = 1;

    private final ThrottledTaskRunner fetches = new ThrottledTaskRunner(
        BitmapTermsQueryBuilder.NAME + "_lookup",
        MAX_CONCURRENT_FETCHES,
        EsExecutors.DIRECT_EXECUTOR_SERVICE
    );
    /** The fetched bitmaps, empty where the document or its value is missing. */
    private final Map<TermsLookup, Optional<String>> fetched = new ConcurrentHashMap<>();
    // TODO: each item of an _msearch is a search of its own, with its own limit, and items run concurrently, so one _msearch can bring
    // several limits' worth of bitmaps onto the coordinating node, where inline bitmaps are limited once for the whole request. Share
    // one limit across the items of a request, or charge the fetched bitmaps to a circuit breaker until the search completes.
    private final AtomicLong usedBytes = new AtomicLong();
    // Read from the node settings by the first fetch, which runs before anything is charged.
    private volatile long limitBytes = -1;
    // The first failure of the request: the limit exceeded, or a fetch that failed.
    private volatile Exception failure;

    /**
     * Returns the bitmap that an earlier fetch of the request read for {@code lookup}, or {@code null} if it has not been fetched.
     */
    Optional<String> fetched(TermsLookup lookup) {
        return fetched.get(lookup);
    }

    /**
     * Runs a fetch once the fetches before it have completed and been charged, unless the request has already failed.
     *
     * @param listener completed with the result of the fetch; completing it charges the fetched bitmap, and the next fetch starts after
     * @param fetch called with a listener once the fetch may run
     */
    void runFetch(
        TermsLookup lookup,
        Settings nodeSettings,
        ActionListener<Optional<String>> listener,
        Consumer<ActionListener<Optional<String>>> fetch
    ) {
        if (limitBytes < 0) {
            limitBytes = HttpTransportSettings.SETTING_HTTP_MAX_CONTENT_LENGTH.get(nodeSettings).getBytes();
        }
        fetches.enqueueTask(new ActionListener<>() {
            @Override
            public void onResponse(Releasable releasable) {
                ActionListener<Optional<String>> releasing = ActionListener.releaseAfter(listener, releasable);
                Exception e = failure;
                if (e != null) {
                    releasing.onFailure(e);
                    return;
                }
                ActionListener.run(releasing.delegateResponse((l, fetchFailure) -> {
                    // recorded before the permit is released, so no queued fetch starts after it
                    failure = fetchFailure;
                    l.onFailure(fetchFailure);
                }).map(result -> {
                    BitmapLookups.this.fetched.put(lookup, result);
                    return result;
                }), fetch::accept);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(e);
            }
        });
    }

    /**
     * Charges the bitmap that one clause will carry.
     *
     * @throws IllegalArgumentException if the lookups of the request expand into more than the limit
     */
    void charge(String base64) {
        assert limitBytes >= 0 : "charged before any fetch ran";
        if (usedBytes.addAndGet(base64.length()) > limitBytes) {
            throw limitExceeded();
        }
    }

    /**
     * Checks that a bitmap of {@code length} base64 characters could still be charged, without charging it, so that a fetch can reject
     * a bitmap over the limit before it builds the string.
     *
     * @throws IllegalArgumentException if the lookups of the request would expand into more than the limit
     */
    void checkFits(long length) {
        assert limitBytes >= 0 : "checked before any fetch ran";
        if (usedBytes.get() + length > limitBytes) {
            throw limitExceeded();
        }
    }

    private IllegalArgumentException limitExceeded() {
        IllegalArgumentException e = new IllegalArgumentException(
            "["
                + BitmapTermsQueryBuilder.NAME
                + "] lookups in this request expand to more than ["
                + ByteSizeValue.ofBytes(limitBytes)
                + "] of bitmaps, the limit set by ["
                + HttpTransportSettings.SETTING_HTTP_MAX_CONTENT_LENGTH.getKey()
                + "]; every clause counts the full size of its bitmap, even when several clauses use the same lookup"
        );
        failure = e;
        return e;
    }
}
