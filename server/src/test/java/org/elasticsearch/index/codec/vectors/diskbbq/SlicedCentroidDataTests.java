/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Sliced merges rebuild the centroids, so exercise the reader directly on the merged segment.
 */
public class SlicedCentroidDataTests extends ESTestCase {
    private static final String SLICE_FIELD = "_slice";
    private static final String VECTOR_FIELD = "vector";
    private static final int SLICES = 4;
    private static final int VECTORS_PER_CLUSTER = 64;
    // Stay above the flat fallback threshold so the writer produces a vector count table for the slices.
    private static final int NUM_DOCS = SLICES * 1024;

    private final KnnVectorsFormat format;
    private final boolean withParents;

    /** Exercise both posting offset layouts for every format that can write sliced segments. */
    @ParametersFactory
    public static Iterable<Object[]> formats() {
        List<Object[]> cases = new ArrayList<>();
        for (boolean withParents : new boolean[] { false, true }) {
            int perParent = withParents ? 2 : 16;
            cases.add(new Object[] { new ES970DiskBBQVectorsFormat(VECTORS_PER_CLUSTER, perParent, SLICE_FIELD), withParents });
            cases.add(new Object[] { new ES970DiskASHVectorsFormat(VECTORS_PER_CLUSTER, perParent, SLICE_FIELD), withParents });
            cases.add(new Object[] { new ESNextDiskBBQVectorsFormat(VECTORS_PER_CLUSTER, perParent, SLICE_FIELD), withParents });
            cases.add(new Object[] { new ESNextDiskASHVectorsFormat(VECTORS_PER_CLUSTER, perParent, SLICE_FIELD), withParents });
        }
        return cases;
    }

    public SlicedCentroidDataTests(@Name("format") KnnVectorsFormat format, @Name("parents") boolean withParents) {
        this.format = format;
        this.withParents = withParents;
    }

    /** Parent ordinals change the size of each entry in the posting offset table. */
    public void testReadCentroidDataOnMergedSlicedSegment() throws IOException {
        IndexWriterConfig config = newIndexWriterConfig().setCodec(TestUtil.alwaysKnnVectorsFormat(format))
            .setIndexSort(new Sort(new SortField(SLICE_FIELD, SortField.Type.STRING, false, SortField.STRING_LAST)))
            .setMergePolicy(new TieredMergePolicy())
            .setMaxBufferedDocs(NUM_DOCS / 2)
            .setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        try (Directory directory = newDirectory(); IndexWriter writer = new IndexWriter(directory, config)) {
            for (int i = 0; i < NUM_DOCS; i++) {
                Document doc = new Document();
                doc.add(SortedDocValuesField.indexedField(SLICE_FIELD, new BytesRef(Integer.toString(i % SLICES))));
                doc.add(
                    new KnnFloatVectorField(
                        VECTOR_FIELD,
                        VectorTestUtils.randomNormalizedFloatVector(16),
                        VectorSimilarityFunction.DOT_PRODUCT
                    )
                );
                writer.addDocument(doc);
            }
            writer.forceMerge(1);
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                CodecReader leaf = (CodecReader) getOnlyLeafReader(reader);
                KnnVectorsReader vectors = leaf.getVectorReader();
                if (vectors instanceof PerFieldKnnVectorsFormat.FieldsReader fieldsReader) {
                    vectors = fieldsReader.getFieldReader(VECTOR_FIELD);
                }
                IVFVectorsReader<?> ivf = (IVFVectorsReader<?>) vectors;
                IVFVectorsReader.FieldEntry entry = ivf.fields.get(leaf.getFieldInfos().fieldInfo(VECTOR_FIELD).number);
                assertEquals(SLICES, entry.numSlices());
                assertThat(entry.numCentroids(), greaterThan(1));
                // The writer adds parents above the square of the configured number of centroids per parent.
                assertThat(entry.numCentroids(), withParents ? greaterThan(2 * 2) : lessThanOrEqualTo(16 * 16));
                try (IVFVectorsReader.CentroidData<?> data = ivf.readCentroidData(VECTOR_FIELD)) {
                    assertNotNull(data);
                    assertEquals(entry.numCentroids(), data.clusterSizes().length);
                    for (int clusterSize : data.clusterSizes()) {
                        assertThat(clusterSize, greaterThan(0));
                    }
                    // A vector can spill into a second posting list.
                    int assignments = Arrays.stream(data.clusterSizes()).sum();
                    assertThat(assignments, both(greaterThanOrEqualTo(NUM_DOCS)).and(lessThanOrEqualTo(2 * NUM_DOCS)));
                }
            }
        }
    }
}
