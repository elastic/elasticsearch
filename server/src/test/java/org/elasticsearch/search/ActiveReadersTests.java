/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search;

import org.elasticsearch.common.UUIDs;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.search.internal.LegacyReaderContext;
import org.elasticsearch.search.internal.ReaderContext;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;

public class ActiveReadersTests extends ESTestCase {

    public void testAddAndGetReader() {
        int numberOfTestContexts = 50;
        AtomicLong idGenerator = new AtomicLong();

        final String sessionId = UUIDs.randomBase64UUID();
        List<String> relocatedSessionIds = randomList(5, 5, UUIDs::randomBase64UUID);
        ActiveReaders activeReaders = new ActiveReaders(sessionId);

        // add a couple of readers, both from same session and relocated ones (different sessionId)
        Map<ShardSearchContextId, ReaderContext> controlData = new HashMap<>();

        Iterator<Long> relocatedIds = randomRelocatedIds(numberOfTestContexts);

        for (int i = 0; i < numberOfTestContexts; i++) {
            final ShardSearchContextId id;
            final ReaderContext readerContext;
            if (randomBoolean()) {
                // normal context from same session
                id = new ShardSearchContextId(sessionId, idGenerator.incrementAndGet());
                readerContext = createRandomReaderContext(id);
                activeReaders.put(readerContext);
            } else {
                // relocated context from different session
                id = new ShardSearchContextId(randomFrom(relocatedSessionIds), relocatedIds.next(), UUIDs.randomBase64UUID());
                long mappingKey = idGenerator.incrementAndGet();
                activeReaders.generateRelocationMapping(id, mappingKey);
                readerContext = createRandomReaderContext(new ShardSearchContextId(sessionId, mappingKey, id.getSearcherId()));
                activeReaders.put(readerContext);
            }
            controlData.put(id, readerContext);
        }

        // check that we can retrieve all of them again correctly
        for (ShardSearchContextId contextId : controlData.keySet()) {
            assertSame(controlData.get(contextId), activeReaders.get(contextId));
        }

        // check a few non-existing context ids
        assertNull(activeReaders.get(new ShardSearchContextId(sessionId, idGenerator.get() + randomLongBetween(1, 100))));
        assertNull(activeReaders.get(new ShardSearchContextId(UUIDs.randomBase64UUID(), randomLongBetween(0, idGenerator.get() * 2))));
    }

    public void testAddPreventAddingSameIdTwice() {
        final String primarySessionId = UUIDs.randomBase64UUID();
        ActiveReaders activeReaders = new ActiveReaders(primarySessionId);
        long id = randomLongBetween(0, 1000);
        String readerId = randomBoolean() ? null : UUIDs.randomBase64UUID();
        ReaderContext readerContext = createRandomReaderContext(new ShardSearchContextId(primarySessionId, id, readerId));
        activeReaders.put(readerContext);

        // putting same context should throw error
        expectThrows(AssertionError.class, () -> activeReaders.put(readerContext));

        // putting context with same id should also throw
        ReaderContext anotherReaderContext = createRandomReaderContext(new ShardSearchContextId(primarySessionId, id, readerId));
        expectThrows(AssertionError.class, () -> activeReaders.put(anotherReaderContext));
    }

    public void testRemove() {
        final String sessionId = UUIDs.randomBase64UUID();
        List<String> relocatedSessionIds = randomList(5, 5, UUIDs::randomBase64UUID);
        int numberOfTestContexts = 50;
        Iterator<Long> relocatedIds = randomRelocatedIds(numberOfTestContexts);

        AtomicLong idGenerator = new AtomicLong();
        ActiveReaders activeReaders = new ActiveReaders(sessionId);

        // add a couple of readers, both from same session and relocated ones (different sessionId)
        Map<ShardSearchContextId, ReaderContext> controlData = new HashMap<>();
        int activeRelocatedContexts = 0;

        for (int i = 0; i < numberOfTestContexts; i++) {
            final ShardSearchContextId id;
            final ReaderContext readerContext;
            if (randomBoolean()) {
                // normal context from same session
                id = new ShardSearchContextId(sessionId, idGenerator.incrementAndGet());
                readerContext = createRandomReaderContext(id);
                activeReaders.put(readerContext);
            } else {
                // relocated context from different session
                id = new ShardSearchContextId(randomFrom(relocatedSessionIds), relocatedIds.next(), UUIDs.randomBase64UUID());
                long mappingKey = idGenerator.incrementAndGet();
                activeReaders.generateRelocationMapping(id, mappingKey);
                readerContext = createRandomReaderContext(new ShardSearchContextId(sessionId, mappingKey, id.getSearcherId()));
                activeReaders.put(readerContext);
                activeRelocatedContexts++;
            }
            controlData.put(id, readerContext);
        }
        assertEquals(controlData.size(), activeReaders.size());
        assertEquals(activeRelocatedContexts, activeReaders.relocationMapSize());

        // remove all contexts in random order
        while (controlData.isEmpty() == false) {
            int lastReaderCount = activeReaders.size();
            int lastRelocationMapCount = activeReaders.relocationMapSize();
            ShardSearchContextId contextId = randomFrom(controlData.keySet());
            assertSame(controlData.remove(contextId), activeReaders.remove(contextId));
            assertEquals(lastReaderCount - 1, activeReaders.size());
            if (contextId.getSessionId().equals(sessionId) == false) {
                assertEquals(lastRelocationMapCount - 1, activeReaders.relocationMapSize());
            } else {
                assertEquals(lastRelocationMapCount, activeReaders.relocationMapSize());
            }
            // trying to remove same id twice should not throw error but return null
            assertNull(activeReaders.remove(contextId));
        }
        assertEquals(0, activeReaders.size());
        assertEquals(0, activeReaders.relocationMapSize());
    }

    public void testRelocatedReaderIsFoundByItsIdWhateverTheSession() {
        final String sessionId = UUIDs.randomBase64UUID();
        ActiveReaders activeReaders = new ActiveReaders(sessionId);

        String idSession = randomBoolean() ? sessionId : UUIDs.randomBase64UUID();
        long originalKey = randomLongBetween(1, 1000);
        ShardSearchContextId id = new ShardSearchContextId(idSession, originalKey, UUIDs.randomBase64UUID());
        long relocatedKey = originalKey + randomLongBetween(1, 1000);
        activeReaders.generateRelocationMapping(id, relocatedKey);
        ReaderContext relocated = createRandomReaderContext(new ShardSearchContextId(sessionId, relocatedKey, id.getSearcherId()));
        activeReaders.putRelocatedReader(relocatedKey, relocated);

        assertSame(relocated, activeReaders.get(id));
        assertSame(relocated, activeReaders.remove(id));
        assertEquals(0, activeReaders.size());
        assertEquals(0, activeReaders.relocationMapSize());
        assertNull(activeReaders.get(id));
        assertNull(activeReaders.remove(id));
    }

    public void testRelocationMappingWithoutReaderDoesNotHideLocalReader() {
        final String sessionId = UUIDs.randomBase64UUID();
        ActiveReaders activeReaders = new ActiveReaders(sessionId);

        ShardSearchContextId id = new ShardSearchContextId(sessionId, randomLongBetween(1, 1000));
        activeReaders.generateRelocationMapping(id, id.getId() + 1);
        ReaderContext local = createRandomReaderContext(id);
        activeReaders.put(local);

        assertSame(local, activeReaders.get(id));
        assertSame(local, activeReaders.remove(id));
        assertEquals(0, activeReaders.size());
        assertEquals(0, activeReaders.relocationMapSize());
    }

    public void testIdOfAnotherSessionWithoutRelocationMappingMatchesNothing() {
        final String sessionId = UUIDs.randomBase64UUID();
        ActiveReaders activeReaders = new ActiveReaders(sessionId);

        ShardSearchContextId localId = new ShardSearchContextId(sessionId, randomLongBetween(1, 1000));
        ReaderContext local = createRandomReaderContext(localId);
        activeReaders.put(local);

        ShardSearchContextId foreignId = new ShardSearchContextId(UUIDs.randomBase64UUID(), localId.getId());
        assertNull(activeReaders.get(foreignId));
        assertNull(activeReaders.remove(foreignId));
        assertSame(local, activeReaders.get(localId));
        assertEquals(1, activeReaders.size());
    }

    private static ReaderContext createRandomReaderContext(ShardSearchContextId id) {
        IndexShard mockShard = Mockito.mock(IndexShard.class);
        ThreadPool mockThreadPool = Mockito.mock(ThreadPool.class);
        Mockito.when(mockThreadPool.relativeTimeInMillis()).thenReturn(System.currentTimeMillis());
        Mockito.when(mockShard.getThreadPool()).thenReturn(mockThreadPool);
        return randomBoolean() || id.isRetryable()
            ? new ReaderContext(id, null, mockShard, null, randomPositiveTimeValue().millis(), randomBoolean(), 0L)
            : new LegacyReaderContext(
                id,
                null,
                mockShard,
                null,
                Mockito.mock(ShardSearchRequest.class),
                randomPositiveTimeValue().millis(),
                0L
            );
    }

    /**
     * Returns exactly {@code count} distinct ids to use for readers relocated from another session. The range overlaps the reader
     * keys generated locally, so a relocated id can collide with a local one.
     */
    private static Iterator<Long> randomRelocatedIds(int count) {
        return randomSubsetOf(count, LongStream.rangeClosed(1, 3L * count).boxed().toList()).iterator();
    }
}
