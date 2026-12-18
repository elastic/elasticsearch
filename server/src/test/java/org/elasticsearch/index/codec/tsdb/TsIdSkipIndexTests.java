/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.codec.tsdb.es819.ES819TSDBDocValuesFormat;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Locale;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class TsIdSkipIndexTests extends ESTestCase {

    public void testIntervalForMatchesSkipperAdvance() throws IOException {
        final int intervalSize = randomBoolean() ? randomFrom(1, 4096) : randomIntBetween(2, 5_000);
        final int maxDocs = randomIntBetween(1, 50_000);
        final int[] ords = new int[maxDocs];
        int ord = randomIntBetween(0, 3);
        for (int doc = 0; doc < maxDocs; doc++) {
            ords[doc] = ord;
            if (randomInt(9) == 0) {
                ord += randomIntBetween(1, 3);
            }
        }

        final TsIdSkipIndex index = TsIdSkipIndex.build(new FixedIntervalSkipper(ords, intervalSize), maxDocs);

        assertNotNull(index);
        for (int probe = -1; probe <= ords[maxDocs - 1] + 1; probe++) {
            final FixedIntervalSkipper reference = new FixedIntervalSkipper(ords, intervalSize);
            reference.advance(probe, Long.MAX_VALUE);
            final int interval = index.intervalFor(probe);
            if (probe < ords[0] || probe > ords[maxDocs - 1]) {
                assertThat("ordinal " + probe, interval, equalTo(-1));
                continue;
            }
            assertThat("ordinal " + probe, index.minDocID(interval), equalTo(reference.minDocID(0)));
            assertThat("ordinal " + probe, index.maxDocID(interval), equalTo(reference.maxDocID(0)));
            // The first document with an ordinal of at least the probe must be inside the interval.
            int firstDoc = 0;
            while (ords[firstDoc] < probe) {
                firstDoc++;
            }
            assertTrue(index.minDocID(interval) <= firstDoc && firstDoc <= index.maxDocID(interval));
        }
    }

    public void testIntervalForMatchesCodecSkipperWithSmallIntervals() throws IOException {
        final int intervalSize = randomIntBetween(2, 64);
        final int ordinals = randomIntBetween(1, 2_000);
        final var format = new ES819TSDBDocValuesFormat(
            intervalSize,
            randomFrom(1, 512),
            randomBoolean(),
            BinaryDVCompressionMode.NO_COMPRESS,
            randomBoolean()
        );
        try (var directory = newDirectory()) {
            final var config = new IndexWriterConfig().setCodec(TestUtil.alwaysDocValuesFormat(format));
            config.setMaxBufferedDocs(IndexWriterConfig.DISABLE_AUTO_FLUSH);
            config.setRAMBufferSizeMB(64);
            try (var writer = new IndexWriter(directory, config)) {
                // The documents of an ordinal are adjacent and the ordinals ascend, as in a time series segment
                for (int ord = 0; ord < ordinals; ord++) {
                    final var value = new BytesRef(String.format(Locale.ROOT, "%08d", ord));
                    for (int copies = randomIntBetween(1, 20); copies > 0; copies--) {
                        final var doc = new Document();
                        doc.add(SortedDocValuesField.indexedField("_tsid", value));
                        writer.addDocument(doc);
                    }
                }
                try (var reader = DirectoryReader.open(writer)) {
                    assertEquals(1, reader.leaves().size());
                    final var leaf = reader.leaves().getFirst().reader();
                    final var index = TsIdSkipIndex.build(leaf.getDocValuesSkipper("_tsid"), leaf.maxDoc());
                    assertNotNull(index);
                    for (int ord = 0; ord < ordinals; ord++) {
                        final var skipper = leaf.getDocValuesSkipper("_tsid");
                        skipper.advance(ord, Long.MAX_VALUE);
                        final int interval = index.intervalFor(ord);
                        assertThat("ordinal " + ord, index.minDocID(interval), equalTo(skipper.minDocID(0)));
                        assertThat("ordinal " + ord, index.maxDocID(interval), equalTo(skipper.maxDocID(0)));
                    }
                    assertThat(index.intervalFor(-1), equalTo(-1));
                    assertThat(index.intervalFor(ordinals), equalTo(-1));
                }
            }
        }
    }

    public void testBuildRejectsOrdinalsThatDecrease() throws IOException {
        final int[] ords = new int[100];
        for (int doc = 0; doc < ords.length; doc++) {
            ords[doc] = doc < 50 ? doc : 10;
        }
        assertThat(TsIdSkipIndex.build(new FixedIntervalSkipper(ords, 10), ords.length), nullValue());
    }

    // Level 0 only fake of a skipper. A codec writes neither any interval size nor ordinals that decrease, so we use this for those.
    private static final class FixedIntervalSkipper extends DocValuesSkipper {
        private final int[] values;
        private final int intervalSize;
        private int minDocID = -1;
        private int maxDocID = -1;

        FixedIntervalSkipper(int[] values, int intervalSize) {
            this.values = values;
            this.intervalSize = intervalSize;
        }

        @Override
        public void advance(int target) {
            if (target >= values.length) {
                minDocID = maxDocID = DocIdSetIterator.NO_MORE_DOCS;
                return;
            }
            minDocID = target / intervalSize * intervalSize;
            maxDocID = Math.min(values.length, minDocID + intervalSize) - 1;
        }

        @Override
        public int numLevels() {
            return 1;
        }

        @Override
        public int minDocID(int level) {
            return minDocID;
        }

        @Override
        public int maxDocID(int level) {
            return maxDocID;
        }

        @Override
        public long minValue(int level) {
            return values[minDocID];
        }

        @Override
        public long maxValue(int level) {
            long max = Long.MIN_VALUE;
            for (int doc = minDocID; doc <= maxDocID; doc++) {
                max = Math.max(max, values[doc]);
            }
            return max;
        }

        @Override
        public int docCount(int level) {
            return maxDocID - minDocID + 1;
        }

        @Override
        public long minValue() {
            long min = Long.MAX_VALUE;
            for (int value : values) {
                min = Math.min(min, value);
            }
            return min;
        }

        @Override
        public long maxValue() {
            long max = Long.MIN_VALUE;
            for (int value : values) {
                max = Math.max(max, value);
            }
            return max;
        }

        @Override
        public int docCount() {
            return values.length;
        }
    }
}
