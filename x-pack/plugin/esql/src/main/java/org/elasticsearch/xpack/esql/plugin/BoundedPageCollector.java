/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.session.SubPlanResultLimit;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Collects the result pages of a plan on the coordinator, failing as soon as they exceed a size limit.
 * <p>
 * The result of a sub-plan ({@code INLINE STATS}, {@code IN} subquery) becomes a local relation of the main plan, capped by
 * {@code esql.intermediate_local_relation_max_size}. The session checks that cap once the sub-plan has completed, so without a
 * limit here the coordinator would buffer the whole result, and a sub-plan that streams its input would read all of it, before
 * the query fails. Measure the same retained bytes as the session. Before rejecting a result, reclaim unused
 * storage in the pages collected since the last compaction.
 */
final class BoundedPageCollector implements Consumer<Page> {
    private final List<Page> pages = new ArrayList<>();
    private long collectedBytes;
    private int nextPageToCompact;
    @Nullable
    private final SubPlanResultLimit resultLimit;

    /**
     * @param resultLimit the limit on the collected pages, or {@code null} to collect without a limit
     */
    BoundedPageCollector(@Nullable SubPlanResultLimit resultLimit) {
        this.resultLimit = resultLimit;
    }

    /**
     * The live list of pages, to be read after collection finishes. It includes the page that crosses the
     * limit so the caller's failure path releases that page with the others.
     */
    List<Page> pages() {
        return pages;
    }

    @Override
    public synchronized void accept(Page page) {
        pages.add(page);
        if (resultLimit == null) {
            return;
        }
        collectedBytes += page.ramBytesUsedByBlocks();
        long limit = resultLimit.maxSize().getBytes();
        if (collectedBytes <= limit) {
            return;
        }
        // Multiple drivers can contribute pages. Keep compaction and accounting together and scan each page at most once.
        while (nextPageToCompact < pages.size()) {
            Page compacted = pages.get(nextPageToCompact).compact();
            try (Page original = pages.set(nextPageToCompact, compacted)) {
                compacted.allowPassingToDifferentDriver();
                collectedBytes -= original.ramBytesUsedByBlocks() - compacted.ramBytesUsedByBlocks();
            }
            nextPageToCompact++;
        }
        if (collectedBytes > limit) {
            throw new IllegalArgumentException(resultLimit.exceededMessage(collectedBytes, true));
        }
    }
}
