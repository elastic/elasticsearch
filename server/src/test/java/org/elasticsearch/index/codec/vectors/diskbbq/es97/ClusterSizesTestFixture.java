/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq.es97;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader;

import java.io.IOException;
import java.util.Arrays;

import static org.elasticsearch.test.ESTestCase.assertThat;
import static org.elasticsearch.test.ESTestCase.newDirectory;
import static org.elasticsearch.test.ESTestCase.newIndexWriterConfig;
import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Checks the per-cluster vector counts that {@link IVFVectorsReader#readCentroidData} reads back for merges, which seed
 * their clustering from them.
 */
final class ClusterSizesTestFixture {

    private static final String FIELD = "vector";
    private static final int DIMS = 16;

    private ClusterSizesTestFixture() {}

    /**
     * Writes {@code numDocs} vectors into a single segment with {@code format} and asserts that each cluster size counts
     * the vectors of its posting list, then runs {@code layoutAssertions} on the same centroid data.
     */
    static void assertClusterSizesAreLoaded(
        KnnVectorsFormat format,
        VectorSimilarityFunction similarity,
        int numDocs,
        CheckedConsumer<IVFVectorsReader.CentroidData<?>, IOException> layoutAssertions
    ) throws IOException {
        IndexWriterConfig iwc = newIndexWriterConfig();
        iwc.setCodec(TestUtil.alwaysKnnVectorsFormat(format));
        iwc.setMergePolicy(NoMergePolicy.INSTANCE);
        // buffer every document into a single segment, as the randomized config could flush several
        iwc.setMaxBufferedDocs(numDocs + 1);
        iwc.setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        try (Directory directory = newDirectory(); IndexWriter writer = new IndexWriter(directory, iwc)) {
            for (int i = 0; i < numDocs; i++) {
                Document document = new Document();
                document.add(new KnnFloatVectorField(FIELD, VectorTestUtils.randomNormalizedFloatVector(DIMS), similarity));
                writer.addDocument(document);
            }
            writer.commit();
            try (IndexReader reader = DirectoryReader.open(writer)) {
                assertThat(reader.leaves(), hasSize(1));
                KnnVectorsReader vectorsReader = ((CodecReader) reader.leaves().get(0).reader()).getVectorReader();
                if (vectorsReader instanceof PerFieldKnnVectorsFormat.FieldsReader fieldsReader) {
                    vectorsReader = fieldsReader.getFieldReader(FIELD);
                }
                assertThat(vectorsReader, instanceOf(IVFVectorsReader.class));
                try (IVFVectorsReader.CentroidData<?> centroidData = ((IVFVectorsReader) vectorsReader).readCentroidData(FIELD)) {
                    assertThat(centroidData, notNullValue());
                    assertThat(centroidData.clusterSizes().length, equalTo(centroidData.centroids().size()));
                    // a vector spilled into a second posting list is counted in both
                    int totalAssignments = Arrays.stream(centroidData.clusterSizes()).sum();
                    assertThat(totalAssignments, both(greaterThanOrEqualTo(numDocs)).and(lessThanOrEqualTo(2 * numDocs)));
                    assertThat(Arrays.stream(centroidData.clusterSizes()).boxed().toList(), everyItem(greaterThan(0)));
                    layoutAssertions.accept(centroidData);
                }
            }
        }
    }
}
