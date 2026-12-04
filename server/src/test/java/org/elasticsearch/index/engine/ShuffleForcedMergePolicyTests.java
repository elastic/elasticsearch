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
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.OneMergeWrappingMergePolicy;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.BaseMergePolicyTestCase;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.test.junit.runner.ESRandomizedRunner;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

@LuceneTestCase.SuppressReproduceLine
@RunWith(ESRandomizedRunner.class)
public class ShuffleForcedMergePolicyTests extends BaseMergePolicyTestCase {
    public void testDiagnostics() throws IOException {
        try (Directory dir = newDirectory()) {
            IndexWriterConfig iwc = newIndexWriterConfig();
            // Disable merging on flush.
            iwc.setMaxFullFlushMergeWaitMillis(0L);
            // Even though we set setMaxFullFlushMergeWaitMillis=0, opening the DirectoryReader
            // might trigger a merge after flushing the in-memory documents. Therefore, we set
            // a high enough number of maxSegmentsPerTier (we index at most 300 documents, and we flush
            // a new segment per 10 documents) that would prevent merging all the segments into one and
            // making the force merge a no-op.
            var tieredMergePolicy = new TieredMergePolicy();
            tieredMergePolicy.setSegmentsPerTier(100);
            MergePolicy mp = new ShuffleForcedMergePolicy(tieredMergePolicy);
            iwc.setMergePolicy(mp);
            boolean sorted = random().nextBoolean();
            if (sorted) {
                iwc.setIndexSort(new Sort(new SortField("sort", SortField.Type.INT)));
            }
            int numDocs = atLeast(100);

            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                for (int i = 0; i < numDocs; i++) {
                    if (i % 10 == 0) {
                        writer.flush();
                    }
                    Document doc = new Document();
                    doc.add(new StringField("id", "" + i, Field.Store.NO));
                    doc.add(new NumericDocValuesField("sort", random().nextInt()));
                    writer.addDocument(doc);
                }
                try (DirectoryReader reader = DirectoryReader.open(writer)) {
                    // We expect at least three segments since that is a more meaningful setup for
                    // testing ShuffleForcedMergePolicy (interleaving old and new segments).
                    assertThat(reader.leaves().size(), greaterThan(2));
                    assertSegmentReaders(reader, leaf -> assertFalse(ShuffleForcedMergePolicy.isInterleavedSegment(leaf)));
                }
                writer.forceMerge(1);
                try (DirectoryReader reader = DirectoryReader.open(writer)) {
                    assertThat(reader.leaves().size(), equalTo(1));
                    assertSegmentReaders(reader, leaf -> assertTrue(ShuffleForcedMergePolicy.isInterleavedSegment(leaf)));
                }
            }
        }
    }

    private void assertSegmentReaders(DirectoryReader reader, Consumer<LeafReader> checkLeaf) {
        for (LeafReaderContext leaf : reader.leaves()) {
            checkLeaf.accept(leaf.reader());
        }
    }

    @Override
    protected MergePolicy mergePolicy() {
        return new ShuffleForcedMergePolicy(newLogMergePolicy());
    }

    @Override
    protected void assertSegmentInfos(MergePolicy policy, SegmentInfos infos) throws IOException {}

    @Override
    protected void assertMerge(MergePolicy policy, MergePolicy.MergeSpecification merge) throws IOException {}

    public void testMergeFinishedIsForwarded() throws IOException {
        AtomicInteger finished = new AtomicInteger();
        try (Directory dir = newDirectory()) {
            IndexWriterConfig iwc = newIndexWriterConfig();
            iwc.setMergePolicy(new ShuffleForcedMergePolicy(countingMergeFinished(newLogMergePolicy(), finished)));
            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                for (int i = 0; i < 2; i++) {
                    Document doc = new Document();
                    doc.add(new StringField("id", Integer.toString(i), Field.Store.NO));
                    writer.addDocument(doc);
                    writer.flush();
                }
                writer.forceMerge(1);
                assertEquals(1, finished.get());
            }
        }
    }

    /** Counts {@code mergeFinished} calls on the merges the wrapped policy produces. */
    private static MergePolicy countingMergeFinished(MergePolicy in, AtomicInteger finished) {
        return new OneMergeWrappingMergePolicy(in, toWrap -> new MergePolicy.OneMerge(toWrap.segments) {
            @Override
            public void mergeFinished(boolean success, boolean segmentDropped) throws IOException {
                toWrap.mergeFinished(success, segmentDropped);
                finished.incrementAndGet();
            }
        });
    }
}
