/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.codecs.StoredFieldsReader;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterNumericDocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.lucene.index.SequentialStoredFieldsLeafReader;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.test.IndexSettingsModule;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Checks that replaying history from an index whose sort order is unrelated to {@code _seq_no} reads
 * a number of {@code _seq_no} doc values that is linear in the number of replayed operations, rather
 * than proportional to the number of batches times the size of the shard.
 */
public class ChangesSnapshotScanCostTests extends EngineTestCase {

    private static final int NUM_DOCS = 50_000;
    private static final int NUM_FLUSHES = 5;
    private static final int NUM_HOSTS = 8;
    private static final int REPLAYED_OPS = 20_000;
    // generous: the ceiling a linear scan stays under, while the per-batch scan this replaced needed about 66 reads per op
    private static final long MAX_READS_PER_OP = 14;

    public void testSeqNoReadsAreLinearWhenIndexSortIsUnrelatedToSeqNo() throws Exception {
        long reads = replayAndCountSeqNoReads(true);
        assertThat(reads, lessThanOrEqualTo(MAX_READS_PER_OP * REPLAYED_OPS));
    }

    public void testSeqNoReadsAreLinearWithoutIndexSort() throws Exception {
        long reads = replayAndCountSeqNoReads(false);
        assertThat(reads, lessThanOrEqualTo(MAX_READS_PER_OP * REPLAYED_OPS));
    }

    private long replayAndCountSeqNoReads(boolean sortedByHost) throws Exception {
        IOUtils.close(engine, store);
        final var previousOptions = seqNoIndexOptions;
        try {
            seqNoIndexOptions = SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY;
            Settings settings = indexSettings();
            IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("index", settings);
            mapperService = createMapperService(settings, defaultMapping(), extraMappers());
            store = createStore();
            Sort indexSort = sortedByHost ? new Sort(new SortField("host", SortField.Type.LONG)) : null;
            engine = createEngine(indexSettings, store, createTempDir(), newMergePolicy(), indexSort);

            int docsPerFlush = NUM_DOCS / NUM_FLUSHES;
            for (int i = 0; i < NUM_DOCS; i++) {
                LuceneDocument document = testDocumentWithTextField();
                document.add(new NumericDocValuesField("host", randomIntBetween(0, NUM_HOSTS - 1)));
                ParsedDocument doc = testParsedDocument(Integer.toString(i), document, new BytesArray("{ \"value\" : \"test\" }"), false);
                engine.index(indexForDoc(doc));
                if ((i + 1) % docsPerFlush == 0) {
                    engine.flush();
                }
            }
            // merging interleaves the hosts of every flushed segment, so seq_nos stop following the index sort
            engine.forceMerge(true, 1, false, UUIDs.randomBase64UUID());
            engine.refresh("test");

            long fromSeqNo = NUM_DOCS - REPLAYED_OPS;
            long toSeqNo = NUM_DOCS - 1;
            AtomicLong reads = new AtomicLong();
            Engine.Searcher searcher = engine.acquireSearcher("test", Engine.SearcherScope.INTERNAL);
            Engine.Searcher countingSearcher = new Engine.Searcher(
                "test",
                new SeqNoReadCountingReader(searcher.getDirectoryReader(), reads),
                searcher.getSimilarity(),
                searcher.getQueryCache(),
                searcher.getQueryCachingPolicy(),
                searcher
            );
            long expectedSeqNo = fromSeqNo;
            try (
                var snapshot = new LuceneChangesSnapshot(
                    engine.config().getMapperService(),
                    countingSearcher,
                    SearchBasedChangesSnapshot.DEFAULT_BATCH_SIZE,
                    fromSeqNo,
                    toSeqNo,
                    true,
                    true,
                    false,
                    RecoverySettings.DEFAULT_MAX_PRELOADED_SOURCE_SIZE.getBytes(),
                    NoopCircuitBreaker.INSTANCE
                )
            ) {
                Translog.Operation op;
                while ((op = snapshot.next()) != null) {
                    assertThat(op.seqNo(), equalTo(expectedSeqNo++));
                }
            }
            assertThat(expectedSeqNo, equalTo(toSeqNo + 1));
            logger.info("sortedByHost [{}]: [{}] _seq_no reads for [{}] ops", sortedByHost, reads.get(), REPLAYED_OPS);
            return reads.get();
        } finally {
            seqNoIndexOptions = previousOptions;
        }
    }

    /** Counts every {@code _seq_no} doc value that is read, whether one at a time or in bulk. */
    private static final class SeqNoReadCountingReader extends FilterDirectoryReader {
        private final AtomicLong reads;

        SeqNoReadCountingReader(DirectoryReader in, AtomicLong reads) throws IOException {
            super(in, new SubReaderWrapper() {
                @Override
                public LeafReader wrap(LeafReader reader) {
                    return new SequentialStoredFieldsLeafReader(reader) {
                        @Override
                        protected StoredFieldsReader doGetSequentialStoredFieldsReader(StoredFieldsReader storedFieldsReader) {
                            return storedFieldsReader;
                        }

                        @Override
                        public NumericDocValues getNumericDocValues(String field) throws IOException {
                            NumericDocValues values = super.getNumericDocValues(field);
                            return values != null && SeqNoFieldMapper.NAME.equals(field) ? new CountingValues(values, reads) : values;
                        }

                        @Override
                        public CacheHelper getCoreCacheHelper() {
                            return in.getCoreCacheHelper();
                        }

                        @Override
                        public CacheHelper getReaderCacheHelper() {
                            return in.getReaderCacheHelper();
                        }
                    };
                }
            });
            this.reads = reads;
        }

        @Override
        protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
            return new SeqNoReadCountingReader(in, reads);
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return in.getReaderCacheHelper();
        }
    }

    private static final class CountingValues extends FilterNumericDocValues {
        private final AtomicLong reads;

        CountingValues(NumericDocValues in, AtomicLong reads) {
            super(in);
            this.reads = reads;
        }

        @Override
        public long longValue() throws IOException {
            reads.incrementAndGet();
            return in.longValue();
        }

        @Override
        public void longValues(int size, int[] docs, int docsOffset, long[] values, int valuesOffset, long defaultValue)
            throws IOException {
            reads.addAndGet(size);
            in.longValues(size, docs, docsOffset, values, valuesOffset, defaultValue);
        }

        @Override
        public void rangeIntoBitSet(int fromDoc, int toDoc, long minValue, long maxValue, FixedBitSet bitSet, int offset)
            throws IOException {
            reads.addAndGet(toDoc - fromDoc);
            in.rangeIntoBitSet(fromDoc, toDoc, minValue, maxValue, bitSet, offset);
        }
    }
}
