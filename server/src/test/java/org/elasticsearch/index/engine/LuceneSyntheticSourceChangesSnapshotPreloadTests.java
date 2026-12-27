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
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * {@link LuceneSyntheticSourceChangesSnapshot} reads the stored fields of a whole window of
 * documents ahead of time when the documents are scattered over the segment, up to a limit. These
 * tests check that every operation is correct whatever part of a window was read ahead of time,
 * and that the memory is counted and given back.
 */
public class LuceneSyntheticSourceChangesSnapshotPreloadTests extends EngineTestCase {

    private static final int NUM_DOCS = 6_000;
    private static final int NUM_FLUSHES = 3;
    private static final int NUM_HOSTS = 8;
    private static final long NO_LIMIT = Long.MAX_VALUE;

    @Override
    protected Settings indexSettings() {
        return Settings.builder()
            .put(super.indexSettings())
            .put(IndexSettings.INDEX_SOFT_DELETES_SETTING.getKey(), true)
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC.name())
            .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
            .build();
    }

    public void testOperationsAreCorrectWhateverIsReadAheadOfTime() throws Exception {
        indexScatteredHistory();
        // a limit of zero turns the read-ahead off; a limit of one byte keeps nothing, as every
        // document is larger
        for (long maxPreloadedBytes : new long[] { 0, 1, 500, 5_000, 50_000, 500_000, NO_LIMIT }) {
            assertEveryOperationIsCorrect(maxPreloadedBytes, randomIntBetween(1, 2048), randomMaxMemory(), new CountingBreaker(NO_LIMIT));
        }
    }

    public void testWindowsWithoutRetainedOperationsDoNotEndTheSnapshot() throws Exception {
        final int prunedDocs = 2_500;
        indexScatteredHistory(prunedDocs);
        long expectedSeqNo = prunedDocs;
        var breaker = new CountingBreaker(NO_LIMIT);
        try (
            var snapshot = new LuceneSyntheticSourceChangesSnapshot(
                engine.config().getMapperService(),
                engine.acquireSearcher("test", Engine.SearcherScope.INTERNAL),
                64,
                randomMaxMemory(),
                0,
                NUM_DOCS - 1,
                false,
                false,
                NO_LIMIT,
                breaker
            )
        ) {
            Translog.Operation op;
            while ((op = snapshot.next()) != null) {
                assertThat(op.seqNo(), equalTo(expectedSeqNo));
                expectedSeqNo++;
            }
        }
        assertThat("every window of pruned operations must be passed over", expectedSeqNo, equalTo((long) NUM_DOCS));
        assertThat(breaker.getUsed(), equalTo(0L));
        // the history was pruned on purpose, so the consistency check of the test framework must not
        // run
        engine.close();
    }

    public void testBreakerBytesAreGivenBackWhenTheSnapshotCloses() throws Exception {
        indexScatteredHistory();
        var breaker = new CountingBreaker(NO_LIMIT);
        assertEveryOperationIsCorrect(NO_LIMIT, 1024, randomMaxMemory(), breaker);
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat("the read-ahead must be counted", breaker.peakUsed, greaterThan(windowBytes()));
    }

    public void testBreakerBytesAreGivenBackWhenTheSnapshotClosesEarly() throws Exception {
        indexScatteredHistory();
        var breaker = new CountingBreaker(NO_LIMIT);
        try (var snapshot = newSnapshot(NO_LIMIT, 1024, randomMaxMemory(), breaker)) {
            assertNotNull(snapshot.next());
            assertThat(breaker.getUsed(), greaterThan(windowBytes()));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testOnlyTheWindowIsCountedWhenReadAheadIsOff() throws Exception {
        indexScatteredHistory();
        var breaker = new CountingBreaker(NO_LIMIT);
        assertEveryOperationIsCorrect(0, 1024, randomMaxMemory(), breaker);
        assertThat(breaker.peakUsed, equalTo(windowBytes()));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testLackOfBreakerHeadroomFallsBackToReadingWhenNeeded() throws Exception {
        indexScatteredHistory();
        final long windowBytes = windowBytes();
        var breaker = new CountingBreaker(windowBytes + 2_000);
        assertEveryOperationIsCorrect(NO_LIMIT, 1024, randomMaxMemory(), breaker);
        assertThat("the fallback must not be recorded as a trip", breaker.trips, equalTo(0));
        assertThat("some fields must have been read ahead", breaker.peakUsed, greaterThan(windowBytes));
        assertThat(breaker.peakUsed, lessThanOrEqualTo(windowBytes + 2_000));
    }

    public void testParentBreakerRefusalFallsBackToReadingWhenNeeded() throws Exception {
        indexScatteredHistory();
        final long windowBytes = windowBytes();
        var breaker = new CountingBreaker(NO_LIMIT);
        breaker.parentLimit = windowBytes + 2_000;
        assertEveryOperationIsCorrect(NO_LIMIT, 1024, randomMaxMemory(), breaker);
        assertTrue("the parent must have been consulted", breaker.trips > 0);
        assertThat(breaker.peakUsed, lessThanOrEqualTo(windowBytes + 2_000));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private long windowBytes() throws IOException {
        var breaker = new CountingBreaker(NO_LIMIT);
        assertEveryOperationIsCorrect(0, 1024, NO_LIMIT, breaker);
        return breaker.peakUsed;
    }

    private long randomMaxMemory() {
        // from a group of a single document to a group of a whole window
        return randomFrom(1L, 200L, 5_000L, 100_000L, NO_LIMIT);
    }

    private void indexScatteredHistory() throws IOException {
        indexScatteredHistory(0);
    }

    private void indexScatteredHistory(int prunedDocs) throws IOException {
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
                ParsedDocument doc = parse(i);
                doc.rootDoc().add(new NumericDocValuesField("host", randomIntBetween(0, NUM_HOSTS - 1)));
                if (i < prunedDocs) {
                    doc.rootDoc().getFields().removeIf(field -> field.name().equals(SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME));
                }
                engine.index(indexForDoc(doc));
                if ((i + 1) % docsPerFlush == 0) {
                    engine.flush();
                }
            }
            // merging interleaves the hosts of every flushed segment, so seq_nos stop following the
            // index sort
            engine.forceMerge(true, 1, false, UUIDs.randomBase64UUID());
            engine.refresh("test");
        } finally {
            seqNoIndexOptions = previousOptions;
        }
    }

    private ParsedDocument parse(long seqNo) {
        var source = new BytesArray("{ \"value\" : \"" + valueOf(seqNo) + "\" }");
        var sourceToParse = new SourceToParse(Long.toString(seqNo), source, XContentType.JSON, routingOf(seqNo));
        return mapperService.documentMapper().parse(sourceToParse);
    }

    private static String valueOf(long seqNo) {
        return "value-" + seqNo % 50 + "x".repeat((int) (seqNo * 31 % 40));
    }

    private static String routingOf(long seqNo) {
        return seqNo % 3 == 0 ? "routing-" + seqNo % 7 : null;
    }

    private LuceneSyntheticSourceChangesSnapshot newSnapshot(
        long maxPreloadedBytes,
        int searchBatchSize,
        long maxMemory,
        CountingBreaker breaker
    ) throws IOException {
        return new LuceneSyntheticSourceChangesSnapshot(
            engine.config().getMapperService(),
            engine.acquireSearcher("test", Engine.SearcherScope.INTERNAL),
            searchBatchSize,
            maxMemory,
            0,
            NUM_DOCS - 1,
            true,
            false,
            maxPreloadedBytes,
            breaker
        );
    }

    private void assertEveryOperationIsCorrect(long maxPreloadedBytes, int searchBatchSize, long maxMemory, CountingBreaker breaker)
        throws IOException {
        long expectedSeqNo = 0;
        try (var snapshot = newSnapshot(maxPreloadedBytes, searchBatchSize, maxMemory, breaker)) {
            Translog.Operation op;
            while ((op = snapshot.next()) != null) {
                String description = "limit [" + maxPreloadedBytes + "] seqNo [" + expectedSeqNo + "]";
                assertThat(description, op.seqNo(), equalTo(expectedSeqNo));
                Translog.Index index = (Translog.Index) op;
                assertThat(description, Uid.decodeId(index.uid()), equalTo(Long.toString(expectedSeqNo)));
                assertThat(description, index.routing(), equalTo(routingOf(expectedSeqNo)));
                Map<String, Object> source = XContentHelper.convertToMap(index.source(), false, XContentType.JSON).v2();
                assertThat(description, source, equalTo(Map.of("value", valueOf(expectedSeqNo))));
                expectedSeqNo++;
            }
        }
        assertThat("limit [" + maxPreloadedBytes + "]", expectedSeqNo, equalTo((long) NUM_DOCS));
        assertThat(breaker.getUsed(), equalTo(0L));
    }
}
