/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.Directory;
import org.elasticsearch.index.engine.SeqNoBatchCollector.SeqNoBatch;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class SeqNoBatchCollectorTests extends ESTestCase {

    /**
     * Seqnos are shuffled against an index sort on another field, spread over several segments,
     * with gaps and with duplicates, which is the layout that makes a top-N collector on
     * {@code _seq_no} expensive.
     */
    public void testCollectsWindowSortedBySeqNoThenDoc() throws IOException {
        List<Long> seqNos = new ArrayList<>();
        int numSeqNos = between(50, 500);
        for (long seqNo = 0; seqNo < numSeqNos; seqNo++) {
            if (rarely()) {
                continue;
            }
            seqNos.add(seqNo);
            if (rarely()) {
                seqNos.add(seqNo);
            }
        }
        Collections.shuffle(seqNos, random());

        boolean withPoints = randomBoolean();
        try (Directory dir = newDirectory()) {
            IndexWriterConfig config = new IndexWriterConfig().setIndexSort(new Sort(new SortField("host", SortField.Type.LONG)));
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (long seqNo : seqNos) {
                    Document doc = new Document();
                    doc.add(new NumericDocValuesField("host", randomIntBetween(0, 5)));
                    doc.add(new NumericDocValuesField(SeqNoFieldMapper.NAME, seqNo));
                    if (withPoints) {
                        doc.add(new LongPoint(SeqNoFieldMapper.NAME, seqNo));
                    }
                    writer.addDocument(doc);
                    if (rarely()) {
                        writer.flush();
                    }
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                long from = between(0, numSeqNos / 2);
                long to = from + between(0, numSeqNos);
                SeqNoBatch batch = searcher.search(
                    SeqNoFieldMapper.rangeQueryForSeqNo(
                        withPoints
                            ? SeqNoFieldMapper.SeqNoIndexOptions.POINTS_AND_DOC_VALUES
                            : SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY,
                        from,
                        to
                    ),
                    SeqNoBatchCollector.manager()
                );

                List<Long> expected = seqNos.stream().filter(s -> s >= from && s <= to).sorted().toList();
                assertEquals(expected.size(), batch.size());
                for (int i = 0; i < batch.size(); i++) {
                    assertEquals(expected.get(i).longValue(), batch.seqNo(i));
                    if (i > 0 && batch.seqNo(i) == batch.seqNo(i - 1)) {
                        assertTrue(batch.doc(i - 1) < batch.doc(i));
                    }
                }
            }
        }
    }

    public void testSliceAndDocOrder() {
        SeqNoBatch batch = new SeqNoBatch(new int[] { 7, 3, 5, 4 }, new long[] { 10, 11, 12, 13 }, 4);
        SeqNoBatch slice = batch.slice(1, 3);
        assertEquals(3, slice.size());
        assertEquals(3, slice.doc(0));
        assertEquals(13, slice.seqNo(2));
        assertArrayEquals(new int[] { 0, 2, 1 }, slice.positionsInDocOrder());
        assertFalse(slice.hasConsecutiveDocs());
        assertTrue(new SeqNoBatch(new int[] { 4, 5, 6 }, new long[] { 1, 2, 3 }, 3).hasConsecutiveDocs());
    }
}
