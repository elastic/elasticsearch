/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader.PostingListBounds;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader.PostingVisitor;
import org.elasticsearch.index.codec.vectors.diskbbq.es94.ES940DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es95.ES950DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.search.vectors.QueryTransformCache;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * A split segment's scan lists the posting lists its budget can reach by their lengths ({@link IVFVectorsReader#postingOrder}), with
 * the fewest entries each format says a list of that length holds. A format that overstated it would leave the list short: the
 * last part of the scan would go on alone, with the same hits, but slower.
 */
public class PostingListBoundsTests extends ESTestCase {

    private static final String FIELD = "vector";

    /**
     * A scan's plan goes by what its format says of the fewest entries a posting list holds, by its length: that holds for every
     * list of a segment, whatever its format, quantization, similarity, doc ids and whether it was flushed or merged.
     * Merged sliced segments write their lists as unsliced ones do.
     */
    public void testPostingListBoundsHoldForEveryList() throws IOException {
        int dims = randomIntBetween(8, 300);
        VectorSimilarityFunction similarity = randomFrom(
            VectorSimilarityFunction.EUCLIDEAN,
            VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT
        );
        int vectors = randomIntBetween(1_000, 3_000);
        int docsPerVector = randomFrom(1, 1, 3, 50); // gaps between the doc ids of a list
        boolean byteVectors = randomBoolean();
        KnnVectorsFormat format = randomFormat(byteVectors);
        // one flushed segment, unless it is merged
        IndexWriterConfig config = new IndexWriterConfig().setCodec(TestUtil.alwaysKnnVectorsFormat(format)).setRAMBufferSizeMB(256);
        int checked = 0;
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, config)) {
            boolean merge = randomBoolean();
            for (int i = 0; i < vectors * docsPerVector; i++) {
                Document doc = new Document();
                if (i % docsPerVector == 0) {
                    doc.add(
                        byteVectors
                            ? new KnnByteVectorField(FIELD, randomBytes(dims), similarity)
                            : new KnnFloatVectorField(FIELD, randomVector(dims), similarity)
                    );
                }
                writer.addDocument(doc);
                if (merge && i % (vectors * docsPerVector / 3) == 0) {
                    writer.flush();
                }
            }
            if (merge) {
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                for (LeafReaderContext context : reader.leaves()) {
                    checked += checkEveryList(context.reader(), dims);
                }
            }
        }
        assertThat(checked, greaterThan(1));
    }

    /** Checks the bounds of each posting list of the leaf, and returns how many lists there are. */
    private static int checkEveryList(LeafReader leaf, int dims) throws IOException {
        KnnVectorsReader vectorsReader = ((CodecReader) leaf).getVectorReader();
        if (vectorsReader instanceof PerFieldKnnVectorsFormat.FieldsReader perField) {
            vectorsReader = perField.getFieldReader(FIELD);
        }
        IVFVectorsReader<?> reader = (IVFVectorsReader<?>) vectorsReader;
        if (reader.numPostingLists(FIELD) == 0) {
            return 0; // its vectors are searched flat
        }
        return checkEveryList(reader, leaf.getFieldInfos().fieldInfo(FIELD), leaf.maxDoc(), dims);
    }

    private static <E extends IVFVectorsReader.FieldEntry> int checkEveryList(
        IVFVectorsReader<E> reader,
        FieldInfo fieldInfo,
        int maxDoc,
        int dims
    ) throws IOException {
        E entry = reader.fields.get(fieldInfo.number);
        PostingListBounds bounds = reader.postingListBounds(fieldInfo, entry);
        boolean isByte = fieldInfo.getVectorEncoding() == VectorEncoding.BYTE;
        KnnVectorValues values = isByte ? reader.getByteVectorValues(FIELD) : reader.getFloatVectorValues(FIELD);
        IVFVectorsReader.QueryTarget target = isByte
            ? new IVFVectorsReader.QueryTarget.ByteQuery(randomBytes(dims), QueryTransformCache.NONE)
            : new IVFVectorsReader.QueryTarget.FloatQuery(randomVector(dims), QueryTransformCache.NONE);
        CentroidIterator lists = reader.getCentroidIterator(
            fieldInfo,
            entry.numCentroids,
            entry.centroidSlice(reader.ivfCentroids),
            target,
            AcceptDocs.fromLiveDocs(null, maxDoc),
            values.size(),
            values,
            1f // every list
        );
        PostingVisitor visitor = reader.getPostingVisitor(
            fieldInfo,
            values,
            entry.postingListSlice(reader.ivfClusters),
            target,
            null,
            entry.centroidSlice(reader.ivfCentroids),
            null
        );
        int listed = 0;
        while (lists.hasNext()) {
            PostingMetadata list = lists.nextPosting();
            long entries = visitor.resetPostingsScorer(list);
            assertThat("list of [" + list.length() + "] bytes", entries, greaterThanOrEqualTo(bounds.fewestEntries(list.length())));
            listed++;
        }
        assertEquals(entry.numCentroids, listed);
        return listed;
    }

    /** A DiskBBQ format: any for float vectors, one that indexes them for byte vectors. */
    private static KnnVectorsFormat randomFormat(boolean byteVectors) {
        int vectorsPerCluster = randomIntBetween(64, 128);
        int centroidsPerParent = randomIntBetween(2, 8);
        QuantEncoding encoding = randomFrom(QuantEncoding.values());
        int formats = byteVectors ? 2 : 7;
        return switch (randomInt(formats - 1)) {
            case 0 -> new ESNextDiskBBQVectorsFormat(encoding, vectorsPerCluster, centroidsPerParent, null);
            case 1 -> new ES970DiskBBQVectorsFormat(encoding, vectorsPerCluster, centroidsPerParent, null);
            case 2 -> new ESNextDiskASHVectorsFormat(vectorsPerCluster, centroidsPerParent, null);
            case 3 -> new ES970DiskASHVectorsFormat(vectorsPerCluster, centroidsPerParent, null);
            case 4 -> new ES950DiskBBQVectorsFormat(encoding, vectorsPerCluster, centroidsPerParent);
            case 5 -> new ES940DiskBBQVectorsFormat(
                randomFrom(
                    ES940DiskBBQVectorsFormat.QuantEncoding.ONE_BIT_4BIT_QUERY,
                    ES940DiskBBQVectorsFormat.QuantEncoding.TWO_BIT_4BIT_QUERY_PACKED,
                    ES940DiskBBQVectorsFormat.QuantEncoding.FOUR_BIT_SYMMETRIC_PACKED,
                    ES940DiskBBQVectorsFormat.QuantEncoding.SEVEN_BIT_SYMMETRIC
                ),
                vectorsPerCluster,
                centroidsPerParent
            );
            case 6 -> new ES920DiskBBQVectorsFormat(vectorsPerCluster, centroidsPerParent);
            default -> throw new AssertionError();
        };
    }

    private static float[] randomVector(int dims) {
        float[] vector = new float[dims];
        for (int i = 0; i < dims; i++) {
            vector[i] = randomFloat();
        }
        return vector;
    }

    private static byte[] randomBytes(int dims) {
        byte[] vector = new byte[dims];
        random().nextBytes(vector);
        return vector;
    }
}
