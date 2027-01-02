/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.LiveVersionMap;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.get;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.isUnsafeForGets;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.maybePutIndex;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.newDeleteVersionValue;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.newIndexVersionValue;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.newLiveVersionMap;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.pruneTombstones;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.putDelete;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.putIndex;
import static org.hamcrest.Matchers.nullValue;

/**
 * What a write to the live version map must still guarantee when a refresh runs at the same time. A real-time get relies on each of
 * these: an entry, an unsafe mark or a tombstone that goes missing lets the indexing shard tell a search shard to read a commit that
 * does not hold the operation.
 */
@LuceneTestCase.AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/149677")
public class StatelessLiveVersionMapConcurrencyTests extends ESTestCase {

    /**
     * An append-only operation that is not recorded marks the version map unsafe, and the map must stay unsafe for gets until the
     * search shards have a commit holding the operation.
     */
    public void testUnsafeMarkSurvivesConcurrentRefresh() throws Exception {
        assertWritesSurviveConcurrentRefreshes((map, iteration) -> {
            maybePutIndex(map, "id", newIndexVersionValue(null, 1, iteration, 1));
            return isUnsafeForGets(map) ? null : "the version map is safe for gets right after an unrecorded operation";
        });
    }

    /**
     * A recorded operation must be found in the version map until the search shards have a commit holding it.
     */
    public void testPutSurvivesConcurrentRefresh() throws Exception {
        assertWritesSurviveConcurrentRefreshes((map, iteration) -> {
            putIndex(map, "id", newIndexVersionValue(null, 1, iteration, 1));
            return get(map, "id") == null ? "the version map has no entry right after a recorded operation" : null;
        });
    }

    /**
     * A delete's tombstone must not be prunable until the search shards have a commit holding the delete.
     */
    public void testTombstoneSurvivesConcurrentRefresh() throws Exception {
        assertWritesSurviveConcurrentRefreshes((map, iteration) -> {
            putDelete(map, "id", newDeleteVersionValue(1, iteration, 1, iteration));
            pruneTombstones(map, Long.MAX_VALUE, Long.MAX_VALUE);
            return get(map, "id") == null ? "the tombstone was pruned right after the delete" : null;
        });
    }

    private interface WriteAndCheck {
        /**
         * Writes to {@code map}, which another thread is refreshing, then checks what the write guarantees.
         *
         * @return what is wrong, or {@code null}
         */
        String run(LiveVersionMap map, long iteration);
    }

    /**
     * Runs {@code writeAndCheck} over and over, each time on a fresh version map that a second thread refreshes continuously. Nothing
     * here acknowledges a commit, so whatever a write puts in the map has to stay there. There are twice as many threads as
     * processors: the losses this looks for need a whole refresh to run between two statements of the writer, which happens when
     * the writer is descheduled there.
     */
    private void assertWritesSurviveConcurrentRefreshes(WriteAndCheck writeAndCheck) throws Exception {
        final int pairs = Runtime.getRuntime().availableProcessors();
        final long deadlineNanos = System.nanoTime() + TimeValue.timeValueSeconds(20).nanos();
        final var failure = new AtomicReference<String>();
        final var threads = new ArrayList<Thread>();
        for (int i = 0; i < pairs; i++) {
            final var mapToRefresh = new AtomicReference<LiveVersionMap>();
            final var done = new AtomicBoolean();
            threads.add(new Thread(() -> {
                while (done.get() == false) {
                    final var map = mapToRefresh.get();
                    if (map != null) {
                        refresh(map);
                    }
                }
            }, "refresher-" + i));
            threads.add(new Thread(() -> {
                try {
                    for (long iteration = 1; failure.get() == null && System.nanoTime() < deadlineNanos; iteration++) {
                        final var map = newLiveVersionMap(new StatelessLiveVersionMapArchive(() -> 0L));
                        mapToRefresh.set(map);
                        final String problem = writeAndCheck.run(map, iteration);
                        if (problem != null) {
                            failure.compareAndSet(null, problem + " (iteration " + iteration + ")");
                        }
                    }
                } finally {
                    done.set(true);
                }
            }, "writer-" + i));
        }
        threads.forEach(Thread::start);
        for (Thread thread : threads) {
            thread.join();
        }
        assertThat(failure.get(), nullValue());
    }

    private static void refresh(LiveVersionMap map) {
        try {
            map.beforeRefresh();
            map.afterRefresh(true);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }
}
