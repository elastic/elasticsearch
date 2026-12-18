/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.test.IndexSettingsModule;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * {@link LuceneChangesSnapshot} reads the stored fields of a whole window of documents ahead of
 * time when the documents are scattered over the segment, up to a limit on the size of the
 * sources. These tests check that every operation is correct whatever part of a window was read
 * ahead of time and whatever part is read when it is needed.
 */
public class LuceneChangesSnapshotPreloadTests extends EngineTestCase {

    private static final int NUM_DOCS = 6_000;
    private static final int NUM_FLUSHES = 3;
    private static final int NUM_HOSTS = 8;

    public void testOperationsAreCorrectWhateverIsReadAheadOfTime() throws Exception {
        indexScatteredHistory();
        long unlimited = Long.MAX_VALUE;
        // a limit of zero turns the read-ahead off; a limit of one byte keeps no source, because every source is larger
        for (long maxPreloadedSourceBytes : new long[] { 0, 1, 500, 5_000, 50_000, 500_000, unlimited }) {
            assertEveryOperationIsCorrect(maxPreloadedSourceBytes, randomIntBetween(1, 2048), new CountingBreaker(Long.MAX_VALUE));
        }
    }

    public void testBreakerBytesAreReleasedWhenTheSnapshotCloses() throws Exception {
        indexScatteredHistory();
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        assertEveryOperationIsCorrect(Long.MAX_VALUE, 1024, breaker);
        assertThat(breaker.getUsed(), equalTo(0L));
        assertTrue("the read-ahead must be accounted", breaker.peakUsed > 0);
    }

    public void testBreakerBytesAreReleasedWhenTheSnapshotClosesEarly() throws Exception {
        indexScatteredHistory();
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        try (var snapshot = newSnapshot(Long.MAX_VALUE, 1024, breaker)) {
            assertNotNull(snapshot.next());
            assertThat(breaker.getUsed(), greaterThan(0L));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testLackOfBreakerHeadroomFallsBackToReadingWhenNeeded() throws Exception {
        indexScatteredHistory();
        final long arrayBytes = accountedArrayBytes();
        var breaker = new CountingBreaker(arrayBytes + 2_000);
        assertEveryOperationIsCorrect(Long.MAX_VALUE, 1024, breaker);
        assertThat("the fallback must not be recorded as a trip", breaker.trips, equalTo(0));
        assertTrue("some sources must have been read ahead", breaker.peakUsed > 0);
        assertThat(breaker.peakUsed, lessThanOrEqualTo(arrayBytes + 2_000L));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testBreakerOverheadIsIncludedInTheHeadroom() throws Exception {
        indexScatteredHistory();
        final long arrayBytes = accountedArrayBytes();
        var breaker = new CountingBreaker((arrayBytes + 1_000) * 2);
        breaker.overhead = 2.0;
        assertEveryOperationIsCorrect(Long.MAX_VALUE, 1024, breaker);
        assertThat(breaker.trips, equalTo(0));
        assertTrue("some sources must have been read ahead", breaker.peakUsed > 0);
        assertThat(breaker.peakUsed, lessThanOrEqualTo(arrayBytes + 1_000L));
    }

    public void testParentBreakerRefusalFallsBackToReadingWhenNeeded() throws Exception {
        indexScatteredHistory();
        final long arrayBytes = accountedArrayBytes();
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        breaker.parentLimit = arrayBytes + 2_000;
        assertEveryOperationIsCorrect(Long.MAX_VALUE, 1024, breaker);
        assertTrue("the parent must have been consulted", breaker.trips > 0);
        assertThat(breaker.peakUsed, lessThanOrEqualTo(arrayBytes + 2_000L));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testOnlyTheArraysAreAccountedWhenReadAheadIsOff() throws Exception {
        indexScatteredHistory();
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        assertEveryOperationIsCorrect(0, 1024, breaker);
        assertThat("only the arrays are accounted", breaker.peakUsed, equalTo(accountedArrayBytes()));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testSnapshotFailsAndReleasesEverythingWhenTheArraysDoNotFit() throws Exception {
        indexScatteredHistory();
        var breaker = new CountingBreaker(accountedArrayBytes() - 1);
        try (Engine.Searcher searcher = engine.acquireSearcher("test", Engine.SearcherScope.INTERNAL)) {
            expectThrows(CircuitBreakingException.class, () -> newSnapshot(searcher, Long.MAX_VALUE, 1024, breaker));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private long accountedArrayBytes() throws IOException {
        var breaker = new CountingBreaker(Long.MAX_VALUE);
        assertEveryOperationIsCorrect(0, 1024, breaker);
        return breaker.peakUsed;
    }

    private void indexScatteredHistory() throws IOException {
        IOUtils.close(engine, store);
        final var previousOptions = seqNoIndexOptions;
        try {
            seqNoIndexOptions = SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY;
            Settings settings = indexSettings();
            IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("index", settings);
            mapperService = createMapperService(settings, defaultMapping(), extraMappers());
            store = createStore();
            Sort indexSort = new Sort(new SortField("host", SortField.Type.LONG));
            engine = createEngine(indexSettings, store, createTempDir(), newMergePolicy(), indexSort);
            int docsPerFlush = NUM_DOCS / NUM_FLUSHES;
            for (int i = 0; i < NUM_DOCS; i++) {
                LuceneDocument document = testDocumentWithTextField();
                document.add(new NumericDocValuesField("host", randomIntBetween(0, NUM_HOSTS - 1)));
                ParsedDocument doc = testParsedDocument(Integer.toString(i), document, new BytesArray(sourceOf(i)), false);
                engine.index(indexForDoc(doc));
                if ((i + 1) % docsPerFlush == 0) {
                    engine.flush();
                }
            }
            // merging interleaves the hosts of every flushed segment, so seq_nos stop following the index sort
            engine.forceMerge(true, 1, false, UUIDs.randomBase64UUID());
            engine.refresh("test");
        } finally {
            seqNoIndexOptions = previousOptions;
        }
    }

    /**
     * The sources have different sizes, so that a limit stops the read-ahead at a different place
     * in every window.
     */
    private static String sourceOf(long seqNo) {
        return "{ \"value\" : \"" + "x".repeat((int) (seqNo * 31 % 400)) + seqNo + "\" }";
    }

    private LuceneChangesSnapshot newSnapshot(long maxPreloadedSourceBytes, int searchBatchSize, CircuitBreaker breaker)
        throws IOException {
        var searcher = engine.acquireSearcher("test", Engine.SearcherScope.INTERNAL);
        return newSnapshot(searcher, maxPreloadedSourceBytes, searchBatchSize, breaker);
    }

    private LuceneChangesSnapshot newSnapshot(
        Engine.Searcher searcher,
        long maxPreloadedSourceBytes,
        int searchBatchSize,
        CircuitBreaker breaker
    ) throws IOException {
        return new LuceneChangesSnapshot(
            engine.config().getMapperService(),
            searcher,
            searchBatchSize,
            0,
            NUM_DOCS - 1,
            true,
            true,
            false,
            maxPreloadedSourceBytes,
            breaker
        );
    }

    private void assertEveryOperationIsCorrect(long maxPreloadedSourceBytes, int searchBatchSize, CircuitBreaker breaker)
        throws IOException {
        long expectedSeqNo = 0;
        try (var snapshot = newSnapshot(maxPreloadedSourceBytes, searchBatchSize, breaker)) {
            Translog.Operation op;
            while ((op = snapshot.next()) != null) {
                assertThat("limit [" + maxPreloadedSourceBytes + "]", op.seqNo(), equalTo(expectedSeqNo));
                Translog.Index index = (Translog.Index) op;
                assertThat(Uid.decodeId(index.uid()), equalTo(Long.toString(expectedSeqNo)));
                assertThat(index.source().utf8ToString(), equalTo(sourceOf(expectedSeqNo)));
                expectedSeqNo++;
            }
            assertFalse("the documents must be scattered, so that the read-ahead is used", snapshot.useSequentialStoredFieldsReader());
        }
        assertThat("limit [" + maxPreloadedSourceBytes + "]", expectedSeqNo, equalTo((long) NUM_DOCS));
    }

    /** Counts the bytes like a breaker does, and trips above its limit. */
    private static class CountingBreaker extends NoopCircuitBreaker {
        private final long limit;
        double overhead = 1.0;
        long parentLimit = Long.MAX_VALUE;
        long used;
        long peakUsed;
        int trips;

        CountingBreaker(long limit) {
            super("counting");
            this.limit = limit;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if ((used + bytes) * overhead > limit || used + bytes > parentLimit) {
                trips++;
                throw new CircuitBreakingException("too much", bytes, limit, Durability.TRANSIENT);
            }
            addWithoutBreaking(bytes);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used += bytes;
            peakUsed = Math.max(peakUsed, used);
        }

        @Override
        public long getUsed() {
            return used;
        }

        @Override
        public long getLimit() {
            return limit;
        }

        @Override
        public double getOverhead() {
            return overhead;
        }
    }
}
