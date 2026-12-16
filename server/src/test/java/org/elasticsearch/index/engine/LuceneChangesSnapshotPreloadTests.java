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
        // a limit of zero or one byte stops the read-ahead after the first document of every window
        for (long maxPreloadedSourceBytes : new long[] { 0, 1, 500, 5_000, 50_000, 500_000, unlimited }) {
            assertEveryOperationIsCorrect(maxPreloadedSourceBytes, randomIntBetween(1, 2048));
        }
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

    private void assertEveryOperationIsCorrect(long maxPreloadedSourceBytes, int searchBatchSize) throws IOException {
        long expectedSeqNo = 0;
        try (
            var snapshot = new LuceneChangesSnapshot(
                engine.config().getMapperService(),
                engine.acquireSearcher("test", Engine.SearcherScope.INTERNAL),
                searchBatchSize,
                0,
                NUM_DOCS - 1,
                true,
                true,
                false,
                maxPreloadedSourceBytes
            )
        ) {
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
}
