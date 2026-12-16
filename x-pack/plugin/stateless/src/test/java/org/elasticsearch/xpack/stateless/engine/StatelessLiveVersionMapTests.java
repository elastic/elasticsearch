/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.LiveVersionMap;
import org.elasticsearch.index.engine.VersionValue;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.test.ESTestCase;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.enforceSafeAccess;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.get;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.getAllCurrent;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.getAllTombstones;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.isUnsafe;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.isUnsafeForGets;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.maybePutIndex;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.newDeleteVersionValue;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.newIndexVersionValue;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.newLiveVersionMap;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.newVersionLookup;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.pruneTombstones;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.putDelete;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.putIndex;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.randomIndexVersionValue;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.reclaimableRefreshRamBytes;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.refreshingBytes;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.safeGenerationForGets;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.uid;
import static org.elasticsearch.index.engine.LiveVersionMapTestUtils.versionLookupSize;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.core.IsEqual.equalTo;

public class StatelessLiveVersionMapTests extends ESTestCase {

    private static final long EMPTY_ARCHIVE_SIZE = RamUsageTester.ramUsed(new StatelessLiveVersionMapArchive(() -> 0L));
    private static final long EMPTY_LVM_SIZE = RamUsageTester.ramUsed(newLiveVersionMap(new StatelessLiveVersionMapArchive(() -> 0L)));

    public void testBasics() {
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong(0);
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        var id = "test";
        Translog.OperationLocation loc = randomOperationLocation();
        var indexVersionValue = newIndexVersionValue(loc, 1, 1, 1);
        putIndex(map, id, indexVersionValue);
        assertEquals(indexVersionValue, get(map, id));
        assertThat(archive.archivePerGeneration().size(), equalTo(0));
        refresh(map);
        assertThat(archive.archivePerGeneration().size(), equalTo(1));
        var archiveMap = archive.archivePerGeneration().get(preCommitGeneration.get() + 1);
        assertThat(versionLookupSize(archiveMap), equalTo(1));
        assertEquals(indexVersionValue, get(map, id));
        flush(map, currentGeneration, preCommitGeneration);
        archive.afterUnpromotablesRefreshed(currentGeneration.get());
        assertNull(get(map, id));
        assertThat(archive.archivePerGeneration().size(), equalTo(0));

        var deleteVersionValue = newDeleteVersionValue(1, 1, 1, 1);
        putDelete(map, id, deleteVersionValue);
        assertEquals(deleteVersionValue, get(map, id));
        assertThat(archive.archivePerGeneration().size(), equalTo(0));
        refresh(map);
        assertEquals(deleteVersionValue, get(map, id));
        assertThat(archive.archivePerGeneration().size(), equalTo(1));
        flush(map, currentGeneration, preCommitGeneration);
        archive.afterUnpromotablesRefreshed(preCommitGeneration.get());
        assertEquals(deleteVersionValue, get(map, id));
        pruneTombstones(map, 2, 1);
        assertNull(get(map, id));

        // - a delete moves id to tombstone
        // - an index with the same id puts the id in the current map
        // - a refresh moves the id to the archive
        // In this case, we should get the new value from the archive.
        indexVersionValue = newIndexVersionValue(loc, 1, 1, 1);
        putIndex(map, id, indexVersionValue);
        assertEquals(indexVersionValue, get(map, id));
        deleteVersionValue = newDeleteVersionValue(2, 2, 2, 2);
        putDelete(map, id, deleteVersionValue);
        assertEquals(deleteVersionValue, get(map, id));
        var indexValueVersion2 = newIndexVersionValue(randomOperationLocation(), 3, 3, 1);
        putIndex(map, id, indexValueVersion2);
        assertThat(archive.archivePerGeneration().size(), equalTo(0));
        refresh(map);
        assertEquals(indexValueVersion2, get(map, id));
        assertThat(archive.archivePerGeneration().size(), equalTo(1));
        archiveMap = archive.archivePerGeneration().get(preCommitGeneration.get() + 1);
        assertThat(versionLookupSize(archiveMap), equalTo(1));
        flush(map, currentGeneration, preCommitGeneration);
        archive.afterUnpromotablesRefreshed(preCommitGeneration.get());
        assertNull(get(map, id));
        assertThat(archive.archivePerGeneration().size(), equalTo(0));
    }

    public void testMultipleRefreshesWithFlush() {
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong(0);
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        var id = "test";
        putIndex(map, id, newIndexVersionValue(randomOperationLocation(), 1, 1, 1));
        assertThat(archive.archivePerGeneration().size(), equalTo(0));
        refresh(map);
        assertThat(archive.archivePerGeneration().size(), equalTo(1));
        var archiveMap = archive.archivePerGeneration().get(preCommitGeneration.get() + 1);
        assertNotNull(archiveMap);
        var update = newIndexVersionValue(randomOperationLocation(), 2, 2, 1);
        putIndex(map, id, update);
        refresh(map);
        assertEquals(update, get(map, id));
        flush(map, currentGeneration, preCommitGeneration);
        // while the commit if propagating to the unpromotables, a new update is added
        var update2 = newIndexVersionValue(randomOperationLocation(), 1, 1, 1);
        putIndex(map, id, update2);
        assertEquals(update2, get(map, id));
        refresh(map);
        // We should have two generations in the archive, since there were two refreshes before and after
        // the generation changed.
        assertThat(archive.archivePerGeneration().size(), equalTo(2));
        archiveMap = archive.archivePerGeneration().get(preCommitGeneration.get());
        assertThat(versionLookupSize(archiveMap), equalTo(1));
        archiveMap = archive.archivePerGeneration().get(preCommitGeneration.get() + 1);
        assertThat(versionLookupSize(archiveMap), equalTo(1));
        assertEquals(update2, get(map, id));
        archive.afterUnpromotablesRefreshed(preCommitGeneration.incrementAndGet());
        assertNull(get(map, id));
        assertThat(archive.archivePerGeneration().size(), equalTo(0));
    }

    /**
     * In the case where a pruneTombstone happens between a refresh and afterUnpromotablesRefreshed,
     * we could return stale value from archive rather than delete from tombstone.
     */
    public void testPruneTombstonesBetweenRefreshAndUnpromotableRefresh() {
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong(0);
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        var id = "test";
        assertThat(archive.getMinDeleteTimestamp(), equalTo(Long.MAX_VALUE));
        putIndex(map, id, newIndexVersionValue(randomOperationLocation(), 1, 1, 1));
        refresh(map);
        assertThat(archive.getMinDeleteTimestamp(), equalTo(Long.MAX_VALUE));
        var deleteVersionValue = newDeleteVersionValue(2, 2, 2, 2);
        putDelete(map, id, deleteVersionValue);
        assertEquals(deleteVersionValue, get(map, id));
        assertThat(archive.getMinDeleteTimestamp(), equalTo(Long.MAX_VALUE));
        refresh(map);
        assertThat(archive.getMinDeleteTimestamp(), equalTo(2L));
        pruneTombstones(map, 3, 3);
        assertEquals(deleteVersionValue, get(map, id));
        // A flush/commit happens
        flush(map, currentGeneration, preCommitGeneration);
        archive.afterUnpromotablesRefreshed(preCommitGeneration.get());
        assertEquals(deleteVersionValue, get(map, id));
        assertThat(archive.getMinDeleteTimestamp(), equalTo(Long.MAX_VALUE));
        pruneTombstones(map, 3, 3);
        assertNull(get(map, id));
    }

    public void testArchiveMinDeleteTimestamp() {
        // current segment generation is 0
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong(0);
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        assertEquals(archive.getMinDeleteTimestamp(), Long.MAX_VALUE);
        // the timestamp is not changed throughout refreshes that don't see deletes
        putIndex(map, "1", newIndexVersionValue(randomOperationLocation(), 1, 1, 1));
        refresh(map);
        assertThat(archive.getMinDeleteTimestamp(), equalTo(Long.MAX_VALUE));

        putDelete(map, "1", newDeleteVersionValue(2, 2, 2, 2));
        assertThat(archive.getMinDeleteTimestamp(), equalTo(Long.MAX_VALUE));
        refresh(map);
        assertThat(archive.getMinDeleteTimestamp(), equalTo(2L));
        // A refresh bringing in an earlier delete timestamp (is it possible?) would update that generation's
        // recorded min delete timestamp.
        putDelete(map, "2", newDeleteVersionValue(2, 2, 2, 1));
        refresh(map);
        assertThat(archive.getMinDeleteTimestamp(), equalTo(1L));
        // New segment generation (flush on index shard)
        preCommitGeneration.incrementAndGet();
        currentGeneration.incrementAndGet();
        putIndex(map, "3", newIndexVersionValue(randomOperationLocation(), 1, 1, 1));
        putDelete(map, "3", newDeleteVersionValue(1, 1, 1, 3));
        refresh(map);
        assertThat(archive.getMinDeleteTimestamp(), equalTo(1L));
        // The commit reaches the search shards
        archive.afterUnpromotablesRefreshed(preCommitGeneration.get());
        assertThat(archive.getMinDeleteTimestamp(), equalTo(3L));
        // New flush, and it gets to the search shards...
        flush(map, currentGeneration, preCommitGeneration);
        archive.afterUnpromotablesRefreshed(preCommitGeneration.get());
        assertThat(archive.getMinDeleteTimestamp(), equalTo(Long.MAX_VALUE));
    }

    /**
     * A refresh hands a lookup holding a delete to an archive generation that already exists, and the search shards acknowledge an
     * older generation while that lookup is being merged in. The archive must still report the delete's timestamp, because that
     * is what keeps the tombstone from being pruned before the search shards have the delete.
     */
    @LuceneTestCase.AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/149677")
    public void testArchiveMinDeleteTimestampWhenAcknowledgementRacesWithMerge() throws Exception {
        final var preCommitGeneration = new AtomicLong(1);
        final var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        final var map = newLiveVersionMap(archive);
        putIndex(map, "1", newIndexVersionValue(null, 1, 1, 1));
        refresh(map);
        assertThat(archive.archivePerGeneration().keySet(), contains(2L));

        final var mergeStarted = new CountDownLatch(1);
        final var continueMerge = new CountDownLatch(1);
        final var lookup = newVersionLookup(new ConcurrentHashMap<>() {
            @Override
            public Set<Map.Entry<BytesRef, VersionValue>> entrySet() {
                mergeStarted.countDown();
                safeAwait(continueMerge);
                return super.entrySet();
            }
        });
        final long deleteTimestamp = randomLongBetween(1, 1000);
        lookup.updateMinDeletedTimestamp(newDeleteVersionValue(2, 2, 1, deleteTimestamp));

        final var refreshThread = new Thread(() -> archive.afterRefresh(lookup), "refresh");
        refreshThread.start();
        // the refresh is copying the lookup into the generation that exists, unless the archive has no need to copy
        assertTrue(waitUntil(() -> mergeStarted.getCount() == 0 || refreshThread.isAlive() == false));
        final var acknowledgeThread = new Thread(() -> archive.afterUnpromotablesRefreshed(1), "acknowledge");
        acknowledgeThread.start();
        // the acknowledgement runs while the copy is paused, unless the archive makes it wait for the copy
        acknowledgeThread.join(TimeValue.timeValueSeconds(1).millis());
        continueMerge.countDown();
        refreshThread.join();
        acknowledgeThread.join();

        assertThat(archive.getMinDeleteTimestamp(), equalTo(deleteTimestamp));
    }

    @LuceneTestCase.AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/149677")
    public void testMapStaysUnsafeForGetsWhenRefreshRunsInsideUnrecordedWrite() throws Exception {
        final var map = newLiveVersionMap(new StatelessLiveVersionMapArchive(() -> 1L));
        writeWithRefreshInside(map, getAllTombstones(map), "1", () -> maybePutIndex(map, "1", newIndexVersionValue(null, 1, 1, 1)));
        assertTrue(isUnsafeForGets(map));
    }

    @LuceneTestCase.AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/149677")
    public void testEntryIsFoundWhenRefreshRunsInsideWrite() throws Exception {
        final var map = newLiveVersionMap(new StatelessLiveVersionMapArchive(() -> 1L));
        writeWithRefreshInside(map, getAllCurrent(map), "1", () -> putIndex(map, "1", newIndexVersionValue(null, 1, 1, 1)));
        assertNotNull(get(map, "1"));
    }

    @LuceneTestCase.AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/149677")
    public void testTombstoneIsKeptWhenRefreshRunsInsideDelete() throws Exception {
        final var map = newLiveVersionMap(new StatelessLiveVersionMapArchive(() -> 1L));
        writeWithRefreshInside(map, getAllCurrent(map), "1", () -> putDelete(map, "1", newDeleteVersionValue(1, 1, 1, 1)));
        // no search shard has the delete yet, however old it is
        pruneTombstones(map, Long.MAX_VALUE, Long.MAX_VALUE);
        assertNotNull(get(map, "1"));
    }

    /**
     * Runs {@code write}, which writes {@code id} to {@code map}, with a whole refresh of {@code map} in the middle of it. The write is
     * stopped at {@code mapItWritesTo}, one of the concurrent maps of {@code map}, after it has read which lookups to write to: a
     * computation holds the entry of {@code id} there, and a write to a concurrent map waits for a computation on the same key.
     */
    private <V> void writeWithRefreshInside(LiveVersionMap map, Map<BytesRef, V> mapItWritesTo, String id, Runnable write)
        throws Exception {
        final var entryHeld = new CountDownLatch(1);
        final var releaseEntry = new CountDownLatch(1);
        final var holdThread = new Thread(() -> mapItWritesTo.compute(uid(id), (uid, value) -> {
            entryHeld.countDown();
            safeAwait(releaseEntry);
            return value;
        }), "hold");
        holdThread.start();
        safeAwait(entryHeld);
        final var writeThread = new Thread(write, "write");
        writeThread.start();
        // the write waits for the entry, unless the version map has no need to write there
        assertTrue(waitUntil(() -> writeThread.getState() == Thread.State.BLOCKED || writeThread.isAlive() == false));
        final var refreshThread = new Thread(() -> refresh(map), "refresh");
        refreshThread.start();
        // the refresh runs while the write is paused, unless the version map makes it wait for the write
        refreshThread.join(TimeValue.timeValueSeconds(1).millis());
        releaseEntry.countDown();
        holdThread.join();
        writeThread.join();
        refreshThread.join();
    }

    public void testUnsafeMapIsRecordedInArchiveUntilUnpromotablesAreRefreshed() {
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong(0);
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        assertFalse(isUnsafe(map));
        assertFalse(isUnsafeForGets(map));
        maybePutIndex(map, "1", newIndexVersionValue(randomOperationLocation(), 1, 1, 1));
        assertTrue(isUnsafe(map));
        assertTrue(isUnsafeForGets(map));
        // A refresh moves the unsafe map from current to old and then to archive.
        // Do at least one refresh
        var localRefreshes = randomIntBetween(1, 5);
        for (int i = 0; i < localRefreshes; i++) {
            // Flushes don't change anything as long as they haven't reached the search shards
            if (randomBoolean()) {
                // flush
                preCommitGeneration.incrementAndGet();
                currentGeneration.incrementAndGet();
            }
            refresh(map);
        }
        // The map can be marked safe for updates but the archive should still be unsafe
        // and force the map to be unsafe for gets.
        assertFalse(isUnsafe(map));
        assertTrue(isUnsafeForGets(map));
        // New flush, and it gets to the search shards...
        flush(map, currentGeneration, preCommitGeneration);
        archive.afterUnpromotablesRefreshed(preCommitGeneration.get());
        assertFalse(isUnsafe(map));
        assertFalse(isUnsafeForGets(map));
    }

    public void testUnsafeMapClearedByUnpromotableRefresh() {
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong();
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        assertFalse(isUnsafe(map));
        assertFalse(isUnsafeForGets(map));
        maybePutIndex(map, "1", newIndexVersionValue(randomOperationLocation(), 1, 1, 1));
        assertTrue(isUnsafe(map));
        assertTrue(isUnsafeForGets(map));
        // A commit happens (e.g. due to a switch from unsafe to safe when a get to an unsafe map is received)
        flush(map, currentGeneration, preCommitGeneration);
        assertThat(archive.getMinSafeGeneration(), Matchers.equalTo(preCommitGeneration.get() + 1));
        // We should still remember that the archive received an unsafe map
        assertFalse(isUnsafe(map));
        assertTrue(isUnsafeForGets(map));
        // It gets to the search shards...
        archive.afterUnpromotablesRefreshed(currentGeneration.get());
        // Since we conservatively wait for one more generation to clear the isUnsafe flag, in this case
        // we would need to wait for an extra commit to clear the flag, although it is not necessary.
        assertFalse(isUnsafe(map));
        assertTrue(isUnsafeForGets(map));
        flush(map, currentGeneration, preCommitGeneration);
        archive.afterUnpromotablesRefreshed(currentGeneration.get());
        assertFalse(isUnsafe(map));
        assertFalse(isUnsafeForGets(map));
    }

    public void testUnsafeMapNotClearedDueToLocalRefresh() {
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong(0);
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        maybePutIndex(map, "1", newIndexVersionValue(randomOperationLocation(), 1, 1, 1));
        // commit, hold on to unpromotable responses
        assertThat(archive.getMinSafeGeneration(), equalTo(-1L));
        flush(map, currentGeneration, preCommitGeneration);
        var minSafeGeneration = archive.getMinSafeGeneration();
        assertThat(minSafeGeneration, Matchers.equalTo(preCommitGeneration.get() + 1));
        // Map is safe for updates since there was a refresh during `flush` above.
        assertFalse(isUnsafe(map));
        assertTrue(isUnsafeForGets(map));
        // while unpromotable refresh is happening, we index more
        maybePutIndex(map, "2", newIndexVersionValue(randomOperationLocation(), 1, 1, 1));
        refresh(map);
        assertThat(archive.getMinSafeGeneration(), Matchers.equalTo(preCommitGeneration.get() + 1));
        archive.afterUnpromotablesRefreshed(currentGeneration.get());
        // Shouldn't be cleared since the commit that is inflight to search shards only had id 1.
        // Safe for updates again due to explicit refresh above.
        assertFalse(isUnsafe(map));
        assertTrue(isUnsafeForGets(map));
        flush(map, currentGeneration, preCommitGeneration);
        archive.afterUnpromotablesRefreshed(currentGeneration.get());
        assertFalse(isUnsafe(map));
        assertFalse(isUnsafeForGets(map));
    }

    /**
     * Due to possibility of parallel indexing and local refreshes during a flush, we'd need to conservatively set minSafeGeneration
     * in the archive to preCommitGeneration + 1, as otherwise we'd risk not seeing some documents that are indexed while a flush is
     * happening and the live version map is unsafe.
     */
    public void testUnsafeMapDataIndexedDuringFlush() {
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong();
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        maybePutIndex(map, "1", newIndexVersionValue(randomOperationLocation(), 1, 0, 1));
        assertTrue(isUnsafe(map));
        assertTrue(isUnsafeForGets(map));
        // Flush starts
        preCommitGeneration.set(currentGeneration.get() + 1);
        // Index data during the flush, after we have committed the index writer, but still unsafe
        assertTrue(isUnsafe(map));
        assertTrue(isUnsafeForGets(map));
        int count = randomIntBetween(1, 3);
        for (int i = 0; i < count; i++) {
            maybePutIndex(map, randomIdentifier(), newIndexVersionValue(randomOperationLocation(), 1, i + 1, 1));
            if (randomBoolean()) {
                refresh(map);
            }
        }
        refresh(map); // A refresh (version_table_flush) that happens after the index writer is committed. See {@link InternalEngine#flush}
        assertThat(archive.getMinSafeGeneration(), Matchers.equalTo(preCommitGeneration.get() + 1));
        currentGeneration.incrementAndGet();
        // Flush ends
        archive.afterUnpromotablesRefreshed(currentGeneration.get());
        // should still be unsafe for gets but safe for updates
        assertFalse(isUnsafe(map));
        assertTrue(isUnsafeForGets(map));
        currentGeneration.incrementAndGet();
        archive.afterUnpromotablesRefreshed(currentGeneration.get());
        assertFalse(isUnsafe(map));
        assertFalse(isUnsafeForGets(map));
    }

    public void testSafeGenerationForGets() {
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong(0);
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        // Nothing unsafe: no generation needed
        assertThat(safeGenerationForGets(map, currentGeneration.get()), equalTo(-1L));
        maybePutIndex(map, "1", newIndexVersionValue(randomOperationLocation(), 1, 1, 1));
        // The unsafe operation is only in the current map, so no committed generation can cover it
        assertThat(safeGenerationForGets(map, currentGeneration.get()), equalTo(-1L));
        flush(map, currentGeneration, preCommitGeneration);
        assertTrue(isUnsafeForGets(map));
        var minSafeGeneration = archive.getMinSafeGeneration();
        assertThat(minSafeGeneration, equalTo(preCommitGeneration.get() + 1));
        // The commit covering minSafeGeneration does not exist yet
        assertThat(safeGenerationForGets(map, currentGeneration.get()), equalTo(-1L));
        flush(map, currentGeneration, preCommitGeneration);
        assertThat(safeGenerationForGets(map, currentGeneration.get()), equalTo(minSafeGeneration));
        // A new unsafe operation in the current map overrides the archive's answer
        maybePutIndex(map, "2", newIndexVersionValue(randomOperationLocation(), 1, 2, 1));
        assertThat(safeGenerationForGets(map, currentGeneration.get()), equalTo(-1L));
        refresh(map);
        assertThat(archive.getMinSafeGeneration(), equalTo(preCommitGeneration.get() + 1));
        assertThat(safeGenerationForGets(map, currentGeneration.get()), equalTo(-1L));
        flush(map, currentGeneration, preCommitGeneration);
        assertThat(safeGenerationForGets(map, currentGeneration.get()), equalTo(archive.getMinSafeGeneration()));
        // Once the unpromotable shards have seen the covering commit, no generation is needed anymore
        archive.afterUnpromotablesRefreshed(currentGeneration.get());
        assertFalse(isUnsafeForGets(map));
        assertThat(safeGenerationForGets(map, currentGeneration.get()), equalTo(-1L));
    }

    public void testArchiveMemoryUsed() throws InterruptedException {
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong(0);
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        // Index and refresh on an unsafe map
        assertEquals(0, archive.getRamBytesUsed());
        assertEquals(0, archive.getReclaimableRamBytes());
        assertEquals(0, archive.getRefreshingRamBytes());
        maybePutIndex(map, "1", randomIndexVersionValue());
        assertEquals(0, archive.getRamBytesUsed());
        assertTrue(isUnsafe(map));
        refresh(map);
        assertEquals(0, archive.getRamBytesUsed());
        // Index and refresh on an safe map
        enforceSafeAccess(map);
        maybePutIndex(map, "2", randomIndexVersionValue());
        assertEquals(0, archive.getRamBytesUsed());
        assertEquals(0, archive.getReclaimableRamBytes());
        refresh(map);
        assertThat(archive.getReclaimableRamBytes(), greaterThan(0L));
        assertEquals(0, archive.getRefreshingRamBytes());
        assertArchiveMemoryBytesUsedIsCorrect(archive);
        flush(map, currentGeneration, preCommitGeneration);
        assertArchiveMemoryBytesUsedIsCorrect(archive);
        assertEquals(0, archive.getReclaimableRamBytes());
        assertThat(archive.getRefreshingRamBytes(), greaterThan(0L));
        archive.afterUnpromotablesRefreshed(currentGeneration.get());
        assertEquals(0, archive.getRamBytesUsed());
        assertEquals(0, archive.getReclaimableRamBytes());
        assertEquals(0, archive.getRefreshingRamBytes());

        // Make sure that a background monitoring process running along with indexing doesn't cause ConcurrentModificationException
        var backgroundArchiveMonitorRunning = new AtomicBoolean(true);
        var backgroundArchiveMonitor = new Thread(() -> {
            while (backgroundArchiveMonitorRunning.get()) {
                assertThat(archive.getRamBytesUsed(), greaterThanOrEqualTo(0L));
                assertThat(archive.getReclaimableRamBytes(), greaterThanOrEqualTo(0L));
                assertThat(archive.getRefreshingRamBytes(), greaterThanOrEqualTo(0L));
            }
        });
        backgroundArchiveMonitor.start();
        // Randomly test indexing (assuming safe map), refresh, flush and unpromotable refresh
        IntStream.range(1, randomIntBetween(10, 20)).forEach(i -> {
            var sizeBeforeIndexing = archive.getRamBytesUsed();
            var noOfOps = randomIntBetween(0, 10);
            IntStream.range(0, noOfOps).forEach(opCounter -> putIndex(map, randomIdentifier(), randomIndexVersionValue()));
            assertEquals(sizeBeforeIndexing, archive.getRamBytesUsed());
            var noOfRefreshes = randomIntBetween(0, 3);
            IntStream.range(0, noOfRefreshes).forEach(refreshCounter -> refresh(map));
            assertArchiveMemoryBytesUsedIsCorrect(archive);
            if (noOfOps > 0) {
                assertThat(reclaimableRefreshRamBytes(map), greaterThan(0L));
            }
            List<Long> flushedGenerations = new ArrayList<>();
            var noOfFlushes = randomIntBetween(0, 3);
            IntStream.range(0, noOfFlushes).forEach(flushCounter -> {
                flush(map, currentGeneration, preCommitGeneration);
                assertArchiveMemoryBytesUsedIsCorrect(archive);
                flushedGenerations.add(currentGeneration.get());
            });
            if (noOfRefreshes > 0 && noOfFlushes > 0) {
                assertEquals(0, archive.getReclaimableRamBytes());
                if (noOfOps > 0) {
                    assertThat(refreshingBytes(map), greaterThan(0L));
                }
            }
            if (randomBoolean()) {
                // Unpromotable refreshes might come back in a different order
                Collections.shuffle(flushedGenerations, random());
            }
            for (var generation : flushedGenerations) {
                archive.afterUnpromotablesRefreshed(generation);
                assertArchiveMemoryBytesUsedIsCorrect(archive);
            }
        });
        assertArchiveMemoryBytesUsedIsCorrect(archive);
        assertEquals(0, refreshingBytes(map));

        backgroundArchiveMonitorRunning.set(false);
        backgroundArchiveMonitor.join();
    }

    public void testLiveVersionMapMemoryUsed() {
        AtomicLong currentGeneration = new AtomicLong(0);
        AtomicLong preCommitGeneration = new AtomicLong(0);
        var archive = new StatelessLiveVersionMapArchive(preCommitGeneration::get);
        var map = newLiveVersionMap(archive);
        long emptyMapActualMemUsed = RamUsageTester.ramUsed(map);
        IntStream.range(0, randomIntBetween(10000, 100000)).forEach(i -> { putIndex(map, randomIdentifier(), randomIndexVersionValue()); });
        var preRefreshActualMemUsed = RamUsageTester.ramUsed(map);
        var preRefreshCalculatedMemUsed = map.ramBytesUsed();
        // The thresholds used here are based on the ones used in {@link LiveVersionMapTests#testRamBytesUsed()}
        // as {@link org.elasticsearch.index.engine.LiveVersionMap.ramBytesUsed} is an under-estimation compared to the
        // actual memory usage.
        assertEquals(preRefreshCalculatedMemUsed, preRefreshActualMemUsed, preRefreshActualMemUsed / 2);
        assertLVMBytesUsedIsCorrect(map);
        refresh(map);
        var postRefreshActualMemUsed = RamUsageTester.ramUsed(map);
        var postRefreshCalculatedMemUsed = map.ramBytesUsed();
        // There is a small variation since we move entries to the archive which is not exactly the same data structure as the LVM map.
        assertEquals(postRefreshActualMemUsed, preRefreshActualMemUsed, preRefreshActualMemUsed / 10);
        assertEquals(preRefreshCalculatedMemUsed, postRefreshCalculatedMemUsed, preRefreshCalculatedMemUsed / 10);
        assertLVMBytesUsedIsCorrect(map);
        flush(map, currentGeneration, preCommitGeneration);
        assertEquals(RamUsageTester.ramUsed(map), postRefreshActualMemUsed);
        assertLVMBytesUsedIsCorrect(map);
        archive.afterUnpromotablesRefreshed(currentGeneration.get());
        assertEquals(RamUsageTester.ramUsed(map), emptyMapActualMemUsed);
        assertLVMBytesUsedIsCorrect(map);
    }

    private static void assertLVMBytesUsedIsCorrect(LiveVersionMap liveVersionMap) {
        var actualMemoryUsed = RamUsageTester.ramUsed(liveVersionMap);
        assertEquals(EMPTY_LVM_SIZE + liveVersionMap.ramBytesUsed(), actualMemoryUsed, actualMemoryUsed / 2);
    }

    private static void assertArchiveMemoryBytesUsedIsCorrect(StatelessLiveVersionMapArchive archive) {
        var actualMemoryUsed = RamUsageTester.ramUsed(archive);
        assertEquals(EMPTY_ARCHIVE_SIZE + archive.getRamBytesUsed(), actualMemoryUsed, actualMemoryUsed / 2);
    }

    private void flush(LiveVersionMap map, AtomicLong currentGeneration, AtomicLong preCommitGeneration) {
        preCommitGeneration.set(currentGeneration.get() + 1);
        refresh(map); // A refresh (version_table_flush) that happens after the index writer is committed. See {@link InternalEngine#flush}
        currentGeneration.incrementAndGet();
    }

    private void refresh(LiveVersionMap map) {
        try {
            map.beforeRefresh();
            map.afterRefresh(randomBoolean());
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private Translog.OperationLocation randomOperationLocation() {
        return randomBoolean()
            ? null
            : new Translog.OperationLocation(new Translog.Location(randomNonNegativeLong(), randomNonNegativeLong(), randomInt()));
    }
}
