/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.vectors;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.index.codec.vectors.diskbbq.CentroidIndexFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.QuantEncoding;
import org.elasticsearch.index.codec.vectors.diskbbq.TestIvfQueryConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TestEsExecutors;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.hamcrest.Matchers.empty;

/**
 * A leaf can retain candidates below the cutoff it shares with the other leaves, depending on when it adopted that cutoff.
 * {@link PostFilterKnnQuery} filters its delegate's un-merged per-leaf candidates, where those would make results differ
 * between runs on the same reader, so a post-filter delegate must search its leaves independently.
 */
public class IVFPostFilterSharedCutoffTests extends ESTestCase {

    private static final String FIELD = "vector";
    private static final int DIMS = 64;
    private static final int K = 10;
    private static final float OVERSAMPLE = 3f;

    /**
     * Clustered vectors over two large and many small segments, with a filter that rejects every doc of the query's own
     * cluster so the result is drawn from the low end of each leaf's candidates. The same query on the same reader must
     * return the same hits whether the leaves are searched one after another or concurrently.
     */
    public void testPostFilteredResultsDoNotDependOnLeafSchedule() throws Exception {
        int numCenters = 100;
        float[][] centers = new float[numCenters][];
        for (int c = 0; c < numCenters; c++) {
            centers[c] = randomUnitVector();
        }
        int[] segmentSizes = new int[32];
        Arrays.fill(segmentSizes, 150);
        segmentSizes[0] = 12000;
        segmentSizes[1] = 8000;
        IndexWriterConfig iwc = new IndexWriterConfig().setCodec(
            TestUtil.alwaysKnnVectorsFormat(new ESNextDiskBBQVectorsFormat(128, 4, null))
        ).setMergePolicy(NoMergePolicy.INSTANCE);
        List<ExecutorService> executors = List.of(
            Executors.newFixedThreadPool(2, TestEsExecutors.testOnlyDaemonThreadFactory("ivf-post-filter-2")),
            Executors.newFixedThreadPool(4, TestEsExecutors.testOnlyDaemonThreadFactory("ivf-post-filter-4")),
            Executors.newFixedThreadPool(8, TestEsExecutors.testOnlyDaemonThreadFactory("ivf-post-filter-8"))
        );
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                int id = 0;
                for (int size : segmentSizes) {
                    for (int d = 0; d < size; d++) {
                        int center = randomInt(numCenters - 1);
                        Document doc = new Document();
                        doc.add(new KnnFloatVectorField(FIELD, near(centers[center]), VectorSimilarityFunction.DOT_PRODUCT));
                        doc.add(new StringField("id", Integer.toString(id++), Field.Store.NO));
                        doc.add(new StringField("pass", center % 5 != 0 ? "y" : "n", Field.Store.NO));
                        writer.addDocument(doc);
                    }
                    writer.commit();
                }
                for (int d = 0; d < id / 10; d++) {
                    writer.deleteDocuments(new Term("id", Integer.toString(randomInt(id - 1))));
                }
                writer.commit();
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                // compile the scoring kernels on every thread first: interpreted and compiled SIMD scores differ by a few ulps
                float[] warmup = near(centers[0]);
                for (int w = 0; w < 3; w++) {
                    search(new IndexSearcher(reader), warmup);
                    for (ExecutorService executor : executors) {
                        search(new IndexSearcher(reader, executor), warmup);
                    }
                }
                List<String> differing = new ArrayList<>();
                for (int q = 0; q < 40; q++) {
                    float[] queryVector = near(centers[5 * randomInt(numCenters / 5 - 1)]);
                    List<Integer> expected = search(new IndexSearcher(reader), queryVector);
                    for (ExecutorService executor : executors) {
                        for (int run = 0; run < 3; run++) {
                            List<Integer> actual = search(new IndexSearcher(reader, executor), queryVector);
                            if (expected.equals(actual) == false) {
                                differing.add("query " + q + ": sequential " + expected + " concurrent " + actual);
                            }
                        }
                    }
                }
                assertThat(differing, empty());
            }
        } finally {
            assertTrue(terminate(executors.toArray(ExecutorService[]::new)));
        }
    }

    /** The sorted doc ids of the hits. Scores are left out: they can shift by a few ulps once the scoring kernels are compiled. */
    private static List<Integer> search(IndexSearcher searcher, float[] queryVector) throws Exception {
        // a cached filter reports a different cost than an uncached one, which is a separate source of variation
        searcher.setQueryCache(null);
        Query filter = new TermQuery(new Term("pass", "y"));
        IVFKnnFloatVectorQuery inner = new IVFKnnFloatVectorQuery(
            FIELD,
            queryVector,
            K,
            100,
            filter,
            0f,
            new TestIvfQueryConfigResolver(CentroidIndexFormat.FLAT, QuantEncoding.ONE_BIT_4BIT_QUERY, false, OVERSAMPLE)
        );
        Query query = new PostFilterKnnQuery(inner, filter, K, FIELD, null, PostFilterKnnQuery.DEFAULT_POST_FILTERING_THRESHOLD);
        TopDocs topDocs = searcher.search(query, (int) Math.ceil(K * OVERSAMPLE));
        List<Integer> hits = new ArrayList<>();
        for (ScoreDoc scoreDoc : topDocs.scoreDocs) {
            hits.add(scoreDoc.doc);
        }
        Collections.sort(hits);
        return hits;
    }

    /** A unit vector close to {@code center}. */
    private static float[] near(float[] center) {
        float[] vector = new float[DIMS];
        for (int i = 0; i < DIMS; i++) {
            vector[i] = center[i] + 0.3f * (randomFloat() - 0.5f);
        }
        VectorUtil.l2normalize(vector);
        return vector;
    }

    private static float[] randomUnitVector() {
        float[] vector = new float[DIMS];
        for (int i = 0; i < DIMS; i++) {
            vector[i] = randomFloat() - 0.5f;
        }
        VectorUtil.l2normalize(vector);
        return vector;
    }
}
