/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.scheduling;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;

public class FailedSearchLoadHeaderTests extends ESTestCase {

    private static SearchLoadMetrics randomLoad() {
        long load = randomLongBetween(1, 1_000_000_000L);
        return new SearchLoadMetrics(load, randomLongBetween(0, load), randomLongBetween(0, 1_000_000_000L));
    }

    public void testRoundTrip() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        SearchLoadMetrics load = randomLoad();
        FailedSearchLoadHeader.write(threadContext, load);
        assertThat(FailedSearchLoadHeader.take(threadContext), equalTo(load));
    }

    public void testTakeRemovesTheHeader() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        FailedSearchLoadHeader.write(threadContext, randomLoad());
        FailedSearchLoadHeader.take(threadContext);
        assertFalse(threadContext.getResponseHeaders().containsKey(FailedSearchLoadHeader.NAME));
        assertThat(FailedSearchLoadHeader.take(threadContext), equalTo(SearchLoadMetrics.EMPTY));
    }

    public void testEmptyLoadWritesNothing() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        FailedSearchLoadHeader.write(threadContext, SearchLoadMetrics.EMPTY);
        assertFalse(threadContext.getResponseHeaders().containsKey(FailedSearchLoadHeader.NAME));
    }

    public void testSeveralValuesAddUp() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        SearchLoadMetrics first = new SearchLoadMetrics(10, 5, 1);
        SearchLoadMetrics second = new SearchLoadMetrics(20, 15, 2);
        FailedSearchLoadHeader.write(threadContext, first);
        FailedSearchLoadHeader.write(threadContext, second);
        assertThat(FailedSearchLoadHeader.take(threadContext), equalTo(new SearchLoadMetrics(30, 20, 3)));
    }

    public void testUnreadableValuesAreIgnored() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.addResponseHeader(FailedSearchLoadHeader.NAME, "2:1,2,3");
        threadContext.addResponseHeader(FailedSearchLoadHeader.NAME, "1:1,2");
        threadContext.addResponseHeader(FailedSearchLoadHeader.NAME, "1:a,b,c");
        threadContext.addResponseHeader(FailedSearchLoadHeader.NAME, "1:4,3,2");
        assertThat(FailedSearchLoadHeader.take(threadContext), equalTo(new SearchLoadMetrics(4, 3, 2)));
        assertFalse(threadContext.getResponseHeaders().containsKey(FailedSearchLoadHeader.NAME));
    }
}
