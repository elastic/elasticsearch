/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.scheduling;

import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

/**
 * Carries the search load of shard query phases that failed on a data node back to the coordinator, as a transport response
 * header.
 * <p>
 * A failure is an exception, which cannot carry the load. A response header travels with an error as with a response, needs no
 * new transport version, and the coordinator {@link #take takes} it off the thread context, so it does not reach the client. A
 * coordinator that does not know it passes it on to the client, which can only happen while a cluster is being upgraded, and it
 * holds nothing but counters. A value that cannot be read is ignored.
 */
public final class FailedSearchLoadHeader {
    private static final Logger logger = LogManager.getLogger(FailedSearchLoadHeader.class);

    static final String NAME = "X-Elasticsearch-Search-Failed-Load";
    private static final String FORMAT = "1:";

    private FailedSearchLoadHeader() {}

    /**
     * Adds {@code load} to the response headers of the current context, to be sent with the response that is sent from it. Does
     * nothing for an empty load.
     */
    public static void write(ThreadContext threadContext, SearchLoadMetrics load) {
        if (load.equals(SearchLoadMetrics.EMPTY)) {
            return;
        }
        threadContext.addResponseHeader(NAME, FORMAT + load.loadNanos() + "," + load.cpuNanos() + "," + load.waitingNanos());
    }

    /**
     * Removes the header from the response headers of the current context and returns the load it carried, added up if there
     * are several, or {@link SearchLoadMetrics#EMPTY} if there is none.
     */
    public static SearchLoadMetrics take(ThreadContext threadContext) {
        SearchLoadMetrics sum = SearchLoadMetrics.EMPTY;
        for (String value : threadContext.takeResponseHeaders(NAME)) {
            SearchLoadMetrics load = parse(value);
            if (load != null) {
                sum = sum.merge(load);
            }
        }
        return sum;
    }

    private static SearchLoadMetrics parse(String value) {
        if (value.startsWith(FORMAT) == false) {
            logger.debug("ignoring the load of a failed search in an unknown format [{}]", value);
            return null;
        }
        String[] parts = value.substring(FORMAT.length()).split(",");
        if (parts.length != 3) {
            logger.debug("ignoring the load of a failed search with [{}] fields instead of [3]", parts.length);
            return null;
        }
        try {
            return new SearchLoadMetrics(Long.parseLong(parts[0]), Long.parseLong(parts[1]), Long.parseLong(parts[2]));
        } catch (NumberFormatException e) {
            logger.debug("ignoring the load of a failed search that cannot be read [{}]", value);
            return null;
        }
    }
}
