/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.fetch;

import org.elasticsearch.core.Releasable;
import org.elasticsearch.search.internal.ShardSearchContextId;

import java.util.Collection;
import java.util.Set;

/**
 * The reader contexts that the fetch of one execution reads, as its coordinator sees them, and who frees them. Either the
 * data nodes keep contexts for the execution, which a {@link FetchContextTracker} frees as soon as the cut and the fetch no
 * longer read them. Or the documents name the readers of the query's snapshot ({@link #QUERY_SNAPSHOT}), which the snapshot
 * frees once the query ends.
 */
public sealed interface QueryFetchContexts extends Releasable permits FetchContextTracker, QueryFetchContexts.QuerySnapshot {

    /**
     * The readers of the query's snapshot. The snapshot keeps them open until the query ends, whatever the fetch read, so
     * the fetch frees none of them.
     */
    QueryFetchContexts QUERY_SNAPSHOT = QuerySnapshot.INSTANCE;

    /**
     * Whether each fetch request asks its node to free the contexts it reads for the last time.
     */
    boolean freeAfterFetch();

    /**
     * The cut ended, and its rows read only the contexts in {@code read}. The others can go.
     */
    void cutEnded(Set<ShardSearchContextId> read);

    /**
     * Their nodes freed the contexts {@code ids} themselves, once they answered the fetch request that read them for the
     * last time.
     */
    void freedByTheirNode(Collection<ShardSearchContextId> ids);

    /**
     * The fetch ended, or the execution failed or was cancelled, so every context left can go. Closing twice does nothing.
     */
    @Override
    void close();

    /**
     * See {@link #QUERY_SNAPSHOT}.
     */
    enum QuerySnapshot implements QueryFetchContexts {
        INSTANCE;

        @Override
        public boolean freeAfterFetch() {
            return false;
        }

        @Override
        public void cutEnded(Set<ShardSearchContextId> read) {}

        @Override
        public void freedByTheirNode(Collection<ShardSearchContextId> ids) {}

        @Override
        public void close() {}
    }
}
