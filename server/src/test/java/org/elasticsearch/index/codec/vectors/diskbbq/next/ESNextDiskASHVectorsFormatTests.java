/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq.next;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopDocsCollector;
import org.apache.lucene.search.TopKnnCollector;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.codec.vectors.ESBaseKnnVectorsFormatTestCase;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.ash.AshProjectionMatrix;
import org.elasticsearch.index.codec.vectors.diskbbq.AshConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfFlushConfigSource;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfMergeConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.search.vectors.ESAcceptDocs;
import org.elasticsearch.search.vectors.ESAcceptDocs.SliceAcceptDocs;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat.MAX_CENTROIDS_PER_PARENT_CLUSTER;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat.MAX_VECTORS_PER_CLUSTER;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat.MIN_CENTROIDS_PER_PARENT_CLUSTER;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat.MIN_VECTORS_PER_CLUSTER;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.elasticsearch.test.ESTestCase.randomIntBetween;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.arrayWithSize;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Tests for {@link ESNextDiskASHVectorsFormat}.
 * Extends the standard Lucene vector format compliance test suite.
 */
public class ESNextDiskASHVectorsFormatTests extends ESBaseKnnVectorsFormatTestCase {

    KnnVectorsFormat format;

    @Override
    protected boolean supportsFloatVectorFallback() {
        return false;
    }

    @Override
    protected VectorSimilarityFunction randomSimilarity() {
        return randomFrom(
            VectorSimilarityFunction.DOT_PRODUCT,
            VectorSimilarityFunction.EUCLIDEAN,
            VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT
        );
    }

    @Override
    protected VectorEncoding randomVectorEncoding() {
        return VectorEncoding.FLOAT32;
    }

    @Override
    public void testSearchWithVisitedLimit() {
        // IVF doesn't enforce visitation limit
    }

    @Override
    public void testAdvance() {
        // TODO re-enable with hierarchical IVF, clustering as it is is flaky
    }

    @Override
    protected Codec getCodec() {
        if (format == null) {
            if (random().nextInt(4) == 0) {
                // the configuration the mapping uses by default, which mostly means 1 bit and no reduction at these sizes
                format = ashDimsDerivedFormat();
            } else if (rarely()) {
                int vectorPerCluster = random().nextInt(2 * MIN_VECTORS_PER_CLUSTER, MAX_VECTORS_PER_CLUSTER);
                format = new ESNextDiskASHVectorsFormat(
                    vectorPerCluster,
                    random().nextInt(MIN_CENTROIDS_PER_PARENT_CLUSTER, MAX_CENTROIDS_PER_PARENT_CLUSTER),
                    null
                );
            } else {
                // run with low numbers to force many clusters with parents
                int vectorPerCluster = random().nextInt(MIN_VECTORS_PER_CLUSTER, 2 * MIN_VECTORS_PER_CLUSTER);
                format = new ESNextDiskASHVectorsFormat(
                    vectorPerCluster,
                    random().nextInt(MIN_CENTROIDS_PER_PARENT_CLUSTER, MAX_CENTROIDS_PER_PARENT_CLUSTER),
                    null
                );
            }
        }
        return TestUtil.alwaysKnnVectorsFormat(format);
    }

    @Override
    protected void assertOffHeapByteSize(LeafReader r, String fieldName) throws IOException {
        var fieldInfo = r.getFieldInfos().fieldInfo(fieldName);

        if (r instanceof CodecReader codecReader) {
            KnnVectorsReader knnVectorsReader = codecReader.getVectorReader();
            if (knnVectorsReader instanceof PerFieldKnnVectorsFormat.FieldsReader fieldsReader) {
                knnVectorsReader = fieldsReader.getFieldReader(fieldName);
            }
            var offHeap = knnVectorsReader.getOffHeapByteSize(fieldInfo);
            long totalByteSize = offHeap.values().stream().mapToLong(Long::longValue).sum();
            assertThat(offHeap, aMapWithSize(3));
            assertThat(totalByteSize, greaterThanOrEqualTo(0L));
        } else {
            throw new AssertionError("unexpected:" + r.getClass());
        }
    }

    public void testAshIndexAndSearch() throws IOException {
        int dimensions = 64;
        int numDocs = 200;
        Codec ashCodec = TestUtil.alwaysKnnVectorsFormat(ashTestFormat());
        try (Directory dir = newDirectory()) {
            IndexWriterConfig iwc = newIndexWriterConfig();
            iwc.setCodec(ashCodec);
            try (IndexWriter w = new IndexWriter(dir, iwc)) {
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    doc.add(new KnnFloatVectorField("f", randomVector(dimensions), VectorSimilarityFunction.DOT_PRODUCT));
                    w.addDocument(doc);
                }
                w.forceMerge(1);
                try (IndexReader reader = DirectoryReader.open(w)) {
                    for (LeafReaderContext ctx : reader.leaves()) {
                        LeafReader leafReader = ctx.reader();
                        float[] query = randomVector(dimensions);
                        TopDocs topDocs = leafReader.searchNearestVectors(
                            "f",
                            query,
                            10,
                            AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
                            Integer.MAX_VALUE
                        );
                        assertThat(topDocs.scoreDocs, arrayWithSize(Math.min(leafReader.maxDoc(), 10)));
                        for (int i = 0; i < topDocs.scoreDocs.length - 1; i++) {
                            assertThat(
                                "Scores should be descending",
                                topDocs.scoreDocs[i].score,
                                greaterThanOrEqualTo(topDocs.scoreDocs[i + 1].score)
                            );
                        }
                    }
                }
            }
        }
    }

    public void testAshAllSimilarityFunctions() throws IOException {
        int dimensions = 64;
        int numDocs = 200;
        Codec ashCodec = TestUtil.alwaysKnnVectorsFormat(ashTestFormat());
        for (VectorSimilarityFunction sim : new VectorSimilarityFunction[] {
            VectorSimilarityFunction.DOT_PRODUCT,
            VectorSimilarityFunction.EUCLIDEAN,
            VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT }) {
            try (Directory dir = newDirectory()) {
                IndexWriterConfig iwc = newIndexWriterConfig();
                iwc.setCodec(ashCodec);
                try (IndexWriter w = new IndexWriter(dir, iwc)) {
                    for (int i = 0; i < numDocs; i++) {
                        Document doc = new Document();
                        doc.add(new KnnFloatVectorField("f", randomVector(dimensions), sim));
                        w.addDocument(doc);
                    }
                    w.forceMerge(1);
                    try (IndexReader reader = DirectoryReader.open(w)) {
                        for (LeafReaderContext ctx : reader.leaves()) {
                            LeafReader leafReader = ctx.reader();
                            float[] query = randomVector(dimensions);
                            TopDocs topDocs = leafReader.searchNearestVectors(
                                "f",
                                query,
                                10,
                                AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
                                Integer.MAX_VALUE
                            );
                            assertThat("similarity=" + sim, topDocs.scoreDocs, arrayWithSize(Math.min(leafReader.maxDoc(), 10)));
                            for (int i = 0; i < topDocs.scoreDocs.length - 1; i++) {
                                assertThat(
                                    "Scores should be descending for " + sim,
                                    topDocs.scoreDocs[i].score,
                                    greaterThanOrEqualTo(topDocs.scoreDocs[i + 1].score)
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * With a dims-derived configuration the writer picks the bits and projected dimensions per field from the
     * dimension it writes, on flush and on merge, and the reader scores with whatever the segment recorded.
     */
    public void testDimsDerivedConfigFollowsFieldDimension() throws IOException {
        Codec ashCodec = TestUtil.alwaysKnnVectorsFormat(ashDimsDerivedFormat());
        int[] fieldDims = { random().nextInt(64, 512), random().nextInt(512, 2049), 2049 };
        try (Directory dir = newDirectory()) {
            IndexWriterConfig iwc = newIndexWriterConfig();
            iwc.setCodec(ashCodec);
            try (IndexWriter w = new IndexWriter(dir, iwc)) {
                int numDocs = random().nextInt(100, 200);
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    for (int f = 0; f < fieldDims.length; f++) {
                        doc.add(new KnnFloatVectorField("f" + f, randomVector(fieldDims[f]), VectorSimilarityFunction.DOT_PRODUCT));
                    }
                    w.addDocument(doc);
                    if (rarely()) {
                        w.commit();
                    }
                }
                w.commit();
                assertDimsDerivedSegments(w, fieldDims);
                w.forceMerge(1);
                assertDimsDerivedSegments(w, fieldDims);
            }
        }
    }

    private void assertDimsDerivedSegments(IndexWriter w, int[] fieldDims) throws IOException {
        try (IndexReader reader = DirectoryReader.open(w)) {
            for (LeafReaderContext ctx : reader.leaves()) {
                LeafReader leafReader = ctx.reader();
                for (int f = 0; f < fieldDims.length; f++) {
                    String field = "f" + f;
                    int dims = fieldDims[f];
                    var expected = IvfSegmentConfig.AshConfig.forDims(dims, null, IvfSegmentConfig.AshConfig.DEFAULT_QUERY_BITS_PER_DIM);
                    ESNextDiskASHVectorsReader ashReader = ashReader(leafReader, field);
                    FieldInfo fieldInfo = leafReader.getFieldInfos().fieldInfo(field);
                    assertEquals("bits for dims [" + dims + "]", expected.bitsPerDim(), ashReader.getBitsPerDimForTest(fieldInfo));
                    assertEquals(
                        "projected dims for dims [" + dims + "]",
                        expected.projectedDims(dims),
                        ashReader.getProjectionMatrix(fieldInfo).nDims()
                    );
                    TopDocs topDocs = leafReader.searchNearestVectors(
                        field,
                        randomVector(dims),
                        10,
                        AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
                        Integer.MAX_VALUE
                    );
                    assertThat(topDocs.scoreDocs, arrayWithSize(Math.min(leafReader.maxDoc(), 10)));
                }
            }
        }
    }

    /**
     * Changing the bits of a field mixes segments written with different bits but the same projection shape. Each
     * segment is read with the bits it recorded, and merging them writes the bits currently configured.
     */
    public void testMixedBitsSegments() throws IOException {
        int dims = random().nextInt(512, 1024);
        int oldBits = 2;
        // not 8: scoring needs at least as many query bits as document bits, and the query bits are 4
        int newBits = randomFrom(1, 3, 4);
        try (Directory dir = newDirectory()) {
            int docsPerWriter = random().nextInt(50, 100);
            for (int bits : new int[] { oldBits, newBits }) {
                IndexWriterConfig iwc = newIndexWriterConfig();
                iwc.setCodec(TestUtil.alwaysKnnVectorsFormat(ashDimsDerivedFormat(bits)));
                iwc.setMergePolicy(NoMergePolicy.INSTANCE);
                try (IndexWriter w = new IndexWriter(dir, iwc)) {
                    for (int i = 0; i < docsPerWriter; i++) {
                        Document doc = new Document();
                        doc.add(new KnnFloatVectorField("f", randomVector(dims), VectorSimilarityFunction.DOT_PRODUCT));
                        w.addDocument(doc);
                    }
                    w.commit();
                }
            }

            try (IndexReader reader = DirectoryReader.open(dir)) {
                Set<Integer> bitsSeen = new HashSet<>();
                for (LeafReaderContext ctx : reader.leaves()) {
                    LeafReader leafReader = ctx.reader();
                    FieldInfo fieldInfo = leafReader.getFieldInfos().fieldInfo("f");
                    ESNextDiskASHVectorsReader ashReader = ashReader(leafReader, "f");
                    bitsSeen.add(ashReader.getBitsPerDimForTest(fieldInfo));
                    assertEquals(
                        IvfSegmentConfig.AshConfig.forDims(dims, null, 4).projectedDims(dims),
                        ashReader.getProjectionMatrix(fieldInfo).nDims()
                    );
                    TopDocs topDocs = leafReader.searchNearestVectors(
                        "f",
                        randomVector(dims),
                        10,
                        AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
                        Integer.MAX_VALUE
                    );
                    assertThat(topDocs.scoreDocs, arrayWithSize(Math.min(leafReader.maxDoc(), 10)));
                }
                assertEquals(Set.of(oldBits, newBits), bitsSeen);
            }

            IndexWriterConfig iwc = newIndexWriterConfig();
            iwc.setCodec(TestUtil.alwaysKnnVectorsFormat(ashDimsDerivedFormat(newBits)));
            try (IndexWriter w = new IndexWriter(dir, iwc)) {
                w.forceMerge(1);
                try (IndexReader reader = DirectoryReader.open(w)) {
                    LeafReader leafReader = getOnlyLeafReader(reader);
                    FieldInfo fieldInfo = leafReader.getFieldInfos().fieldInfo("f");
                    assertEquals(newBits, ashReader(leafReader, "f").getBitsPerDimForTest(fieldInfo));
                    TopDocs topDocs = leafReader.searchNearestVectors(
                        "f",
                        randomVector(dims),
                        10,
                        AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
                        Integer.MAX_VALUE
                    );
                    assertThat(topDocs.scoreDocs, arrayWithSize(10));
                }
            }
        }
    }

    /**
     * Each segment's projection matrix records an id of its own and the size of the sample it was learned from, which
     * survive reading the segment back.
     */
    public void testProjectionMatrixRecordsIdentity() throws IOException {
        int dims = 64;
        // the configuration of ashTestFormat; segments are flushed, so they sample with the flush training factor
        IvfSegmentConfig.AshConfig config = IvfSegmentConfig.AshConfig.defaults();
        int nDims = config.projectedDims(dims);
        int maxSample = config.flushTrainingFactor() * dims;
        // at least twice as many vectors as projected dimensions, so that each projection is learned
        int[] docsPerSegment = new int[] { randomIntBetween(2 * nDims, maxSample - 1), randomIntBetween(maxSample, 2 * maxSample) };
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashTestFormat()))) {
            writeSegments(w, dims, plantedSubspace(dims), docsPerSegment);
            List<AshProjectionMatrix> matrices = projectionMatrices(w);
            assertThat(matrices, hasSize(docsPerSegment.length));
            Set<UUID> ids = new HashSet<>();
            for (int s = 0; s < matrices.size(); s++) {
                AshProjectionMatrix matrix = matrices.get(s);
                assertThat(matrix.kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
                assertThat(matrix.trainingSampleSize(), equalTo(Math.min(maxSample, docsPerSegment[s])));
                ids.add(matrix.id());
            }
            assertThat("every segment learned its own projection", ids, hasSize(docsPerSegment.length));
        }
    }

    /**
     * A merge looks up each input segment's projection matrix with that segment's own field number, which can differ from
     * the merged segment's: here {@code addIndexes} merges a segment that numbers the field differently. A warm start with
     * too few vectors returns the inherited matrix unchanged, so the merged segment shows which matrix it inherited.
     */
    public void testMergeInheritsByFieldNameAcrossFieldNumbers() throws IOException {
        int dims = 64;
        int nDims = IvfSegmentConfig.AshConfig.defaults().projectedDims(dims);
        int docs = 2 * nDims + 10;
        try (Directory source = newDirectory(); Directory target = newDirectory()) {
            try (IndexWriter w = new IndexWriter(source, segmentPerCommitConfig(ashTestFormat()))) {
                for (int i = 0; i < docs; i++) {
                    Document doc = new Document();
                    // another ASH field of the same shape comes first, so it takes the field number the target gives "f": looked
                    // up by the merged segment's field number, its learned matrix would be inherited instead of "f"'s
                    doc.add(new KnnFloatVectorField("a", VectorTestUtils.randomFloatVector(dims), VectorSimilarityFunction.EUCLIDEAN));
                    doc.add(new KnnFloatVectorField("f", VectorTestUtils.randomFloatVector(dims), VectorSimilarityFunction.EUCLIDEAN));
                    doc.add(new StringField("id", Integer.toString(i), Field.Store.NO));
                    w.addDocument(doc);
                }
                w.commit();
                // fewer live vectors than the merge needs to refine the inherited matrix, so it inherits it unchanged
                for (int i = 0; i < docs - (2 * nDims - 1); i++) {
                    w.deleteDocuments(new Term("id", Integer.toString(i)));
                }
                w.commit();
            }
            try (
                DirectoryReader sourceReader = DirectoryReader.open(source);
                IndexWriter w = new IndexWriter(target, segmentPerCommitConfig(ashTestFormat()))
            ) {
                assertThat(sourceReader.leaves(), hasSize(1));
                LeafReader sourceLeaf = sourceReader.leaves().get(0).reader();
                FieldInfo sourceField = sourceLeaf.getFieldInfos().fieldInfo("f");
                AshProjectionMatrix sourceMatrix = ashReader(sourceLeaf, "f").getProjectionMatrix(sourceField);
                assertThat(sourceMatrix.kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));

                Document doc = new Document();
                doc.add(new KnnFloatVectorField("f", VectorTestUtils.randomFloatVector(dims), VectorSimilarityFunction.EUCLIDEAN));
                w.addDocument(doc);
                w.commit();
                w.addIndexes((CodecReader) sourceLeaf);
                w.commit();
                try (DirectoryReader reader = DirectoryReader.open(w)) {
                    LeafReader merged = reader.leaves()
                        .stream()
                        .map(LeafReaderContext::reader)
                        .filter(r -> r.maxDoc() > 1)
                        .findFirst()
                        .orElseThrow();
                    FieldInfo mergedField = merged.getFieldInfos().fieldInfo("f");
                    assertThat("the field is numbered differently", mergedField.number, not(equalTo(sourceField.number)));
                    assertThat(
                        "the source numbers another ASH field as the target numbers this one",
                        sourceLeaf.getFieldInfos().fieldInfo(mergedField.number).name,
                        equalTo("a")
                    );
                    AshProjectionMatrix mergedMatrix = ashReader(merged, "f").getProjectionMatrix(mergedField);
                    assertThat("inherited the source segment's matrix of the field", mergedMatrix.id(), equalTo(sourceMatrix.id()));
                }
            }
        }
    }

    /**
     * A merge reuses as-is the projection matrix of the input with the most vectors among those learned from a full
     * sample, when it fits the merged vectors as here, where all come from one distribution: keeping its id, so that the
     * merged segment shares W with the segments that still use it.
     */
    public void testMergeReusesFullSampleProjectionOfMostVectors() throws IOException {
        int dims = 64;
        // the configuration of ashTestFormat
        IvfSegmentConfig.AshConfig config = IvfSegmentConfig.AshConfig.defaults();
        assertThat(ESNextDiskASHVectorsWriter.inheritsProjection(config, dims), is(true));
        int fullSample = config.trainingFactor() * dims;
        int smaller = randomIntBetween(fullSample, 2 * fullSample);
        int larger = smaller + randomIntBetween(1, fullSample);
        // either order, so that the number of vectors decides rather than the order of the segments
        int[] docsPerSegment = random().nextBoolean() ? new int[] { smaller, larger } : new int[] { larger, smaller };
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashTestFormat()))) {
            writeSegments(w, dims, plantedSubspace(dims), docsPerSegment);
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            for (AshProjectionMatrix input : inputs) {
                assertThat(input.kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
                assertThat("learned from a full sample", input.trainingSampleSize(), greaterThanOrEqualTo(fullSample));
            }
            assertThat(inputs.get(0).id(), not(equalTo(inputs.get(1).id())));
            AshProjectionMatrix expected = inputs.get(docsPerSegment[0] == larger ? 0 : 1);

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged, hasSize(1));
            assertThat(merged.get(0).id(), equalTo(expected.id()));
            assertThat(merged.get(0).trainingSampleSize(), equalTo(expected.trainingSampleSize()));
            assertThat(merged.get(0).wT(), equalTo(expected.wT()));
        }
    }

    /**
     * A merge keeps the W of the input with the most vectors only if it fits the merged vectors about as well as refining
     * it would. Here the inputs' vectors come from different distributions, as when the distribution of the indexed data
     * shifts, so the larger input's W, learned from its own, misses much of the other's energy, and the merge refines it
     * into a new W instead.
     */
    public void testMergeRefinesProjectionThatDoesNotFitMergedVectors() throws IOException {
        int dims = 64;
        // the configuration of ashTestFormat
        IvfSegmentConfig.AshConfig config = IvfSegmentConfig.AshConfig.defaults();
        assertThat(ESNextDiskASHVectorsWriter.inheritsProjection(config, dims), is(true));
        int fullSample = config.trainingFactor() * dims;
        int smaller = randomIntBetween(fullSample, 2 * fullSample);
        int larger = smaller + randomIntBetween(1, fullSample);
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashTestFormat()))) {
            // two distributions
            writeSegments(w, dims, plantedSubspace(dims), new int[] { larger });
            writeSegments(w, dims, plantedSubspace(dims), new int[] { smaller });
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            for (AshProjectionMatrix input : inputs) {
                assertThat("learned from a full sample", input.trainingSampleSize(), greaterThanOrEqualTo(fullSample));
            }

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged, hasSize(1));
            assertThat(merged.get(0).id(), not(in(inputs.stream().map(AshProjectionMatrix::id).toList())));
            assertThat(merged.get(0).kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
        }
    }

    /**
     * Without an input projection matrix learned from a full sample, a merge warm-starts from a learned input matrix,
     * which refines it into a new matrix with a new id, learned from the merged sample.
     */
    public void testMergeWarmStartsWithoutFullSampleProjection() throws IOException {
        int dims = 64;
        // the configuration of ashTestFormat
        IvfSegmentConfig.AshConfig config = IvfSegmentConfig.AshConfig.defaults();
        assertThat(ESNextDiskASHVectorsWriter.inheritsProjection(config, dims), is(true));
        int fullSample = config.trainingFactor() * dims;
        // at least twice as many vectors as projected dimensions, so that each projection is learned
        int minLearned = 2 * config.projectedDims(dims);
        int[] docsPerSegment = new int[] { randomIntBetween(minLearned, fullSample - 1), randomIntBetween(minLearned, fullSample - 1) };
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashTestFormat()))) {
            writeSegments(w, dims, plantedSubspace(dims), docsPerSegment);
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            for (AshProjectionMatrix input : inputs) {
                assertThat(input.kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
                assertThat("learned from less than a full sample", input.trainingSampleSize(), lessThan(fullSample));
            }

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged, hasSize(1));
            assertThat(merged.get(0).id(), not(in(inputs.stream().map(AshProjectionMatrix::id).toList())));
            assertThat(merged.get(0).kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
            assertThat(merged.get(0).trainingSampleSize(), equalTo(Math.min(fullSample, docsPerSegment[0] + docsPerSegment[1])));
        }
    }

    /**
     * Flushes learn W from a sample of the flush training factor, and merges from one of the configured merge training
     * factor. With a merge factor below the flush factor, a flushed segment with more vectors than a merge sample but fewer
     * than a flush sample learns from all of them; and a merge, warm-starting as no input has a full merge sample, caps its
     * sample at the merge factor.
     */
    public void testFlushAndMergeUseTheirOwnTrainingFactors() throws IOException {
        int dims = 64;
        int mergeFactor = 5;
        IvfSegmentConfig.AshConfig config = new IvfSegmentConfig.AshConfig(
            IvfSegmentConfig.AshConfig.DEFAULT_PROJECTED_DIMS_FRACTION,
            IvfSegmentConfig.AshConfig.DEFAULT_MAX_PROJECTED_DIMS,
            IvfSegmentConfig.AshConfig.DEFAULT_BITS_PER_DIM,
            IvfSegmentConfig.AshConfig.DEFAULT_QUERY_BITS_PER_DIM,
            0,
            mergeFactor
        );
        assertThat(ESNextDiskASHVectorsWriter.inheritsProjection(config, dims), is(true));
        assertThat("the factors differ", config.flushTrainingFactor(), greaterThan(mergeFactor));
        int mergeSample = mergeFactor * dims;
        // enough vectors to learn W, fewer than a merge sample each, more than one together
        int minLearned = 2 * config.projectedDims(dims);
        int minDocs = Math.max(minLearned, mergeSample / 2 + 1);
        assertThat(minDocs, lessThan(mergeSample));
        int[] docsPerSegment = new int[] { randomIntBetween(minDocs, mergeSample - 1), randomIntBetween(minDocs, mergeSample - 1) };
        ESNextDiskASHVectorsFormat format = ashFormat(AshConfigResolver.fixed(config));
        // in an index of its own, as a segment with a full merge sample would be reused by the merge below
        int flushSample = config.flushTrainingFactor() * dims;
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(format))) {
            int docs = randomIntBetween(mergeSample + 1, flushSample - 1);
            writeSegments(w, dims, plantedSubspace(dims), new int[] { docs });
            List<AshProjectionMatrix> flushed = projectionMatrices(w);
            assertThat(flushed, hasSize(1));
            assertThat("a flush samples with the flush factor", flushed.get(0).trainingSampleSize(), equalTo(docs));
        }
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(format))) {
            writeSegments(w, dims, plantedSubspace(dims), docsPerSegment);
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            for (int s = 0; s < inputs.size(); s++) {
                assertThat(inputs.get(s).kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
                assertThat("a flush learns from all its vectors", inputs.get(s).trainingSampleSize(), equalTo(docsPerSegment[s]));
            }

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged, hasSize(1));
            assertThat(merged.get(0).id(), not(in(inputs.stream().map(AshProjectionMatrix::id).toList())));
            assertThat("a merge caps its sample at the merge factor", merged.get(0).trainingSampleSize(), equalTo(mergeSample));
        }
    }

    /**
     * The merge prefers the full-sample matrix used by the most live vectors: an input that has more vectors but most of
     * them deleted loses to a smaller input whose vectors are all live.
     */
    public void testMergeReusesProjectionOfMostLiveVectors() throws IOException {
        int dims = 64;
        // the configuration of ashTestFormat
        IvfSegmentConfig.AshConfig config = IvfSegmentConfig.AshConfig.defaults();
        assertThat(ESNextDiskASHVectorsWriter.inheritsProjection(config, dims), is(true));
        int fullSample = config.trainingFactor() * dims;
        int liveDocs = randomIntBetween(fullSample, 2 * fullSample);
        int mostlyDeletedDocs = 2 * liveDocs;
        int deleted = mostlyDeletedDocs - liveDocs / 2;
        boolean mostlyDeletedFirst = random().nextBoolean();
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashTestFormat()))) {
            int[] docsPerSegment = mostlyDeletedFirst
                ? new int[] { mostlyDeletedDocs, liveDocs }
                : new int[] { liveDocs, mostlyDeletedDocs };
            int[] firstIds = writeSegments(w, dims, plantedSubspace(dims), docsPerSegment);
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            for (AshProjectionMatrix input : inputs) {
                assertThat("learned from a full sample", input.trainingSampleSize(), greaterThanOrEqualTo(fullSample));
            }
            AshProjectionMatrix expected = inputs.get(mostlyDeletedFirst ? 1 : 0);
            // delete most of the larger segment's documents, leaving it fewer live vectors than the other
            int firstOfMostlyDeleted = firstIds[mostlyDeletedFirst ? 0 : 1];
            for (int i = 0; i < deleted; i++) {
                w.deleteDocuments(new Term("id", Integer.toString(firstOfMostlyDeleted + i)));
            }
            w.commit();

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged, hasSize(1));
            assertThat(merged.get(0).id(), equalTo(expected.id()));
        }
    }

    /**
     * A segment whose vectors are all deleted, kept in the merge by a document without a vector, does not decide the
     * merged segment's W, even with a full-sample matrix. Here the other input has too few vectors to learn W, so the
     * merged segment, with as few, uses the seeded projection; reusing the deleted vectors' W would keep it unchecked, as
     * too few vectors are left to check its fit.
     */
    public void testMergeIgnoresProjectionOfSegmentWithoutLiveVectors() throws IOException {
        int dims = 64;
        // the configuration of ashTestFormat
        IvfSegmentConfig.AshConfig config = IvfSegmentConfig.AshConfig.defaults();
        int fullSample = config.trainingFactor() * dims;
        int nDims = config.projectedDims(dims);
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashTestFormat()))) {
            int deletedDocs = randomIntBetween(fullSample, 2 * fullSample);
            float[] planted = plantedSubspace(dims);
            for (float[] vector : VectorTestUtils.plantedVectors(random(), dims, PLANTED_RANK, deletedDocs, planted)) {
                Document doc = new Document();
                doc.add(new StringField("deleted", "true", Field.Store.NO));
                doc.add(new KnnFloatVectorField("f", vector, VectorSimilarityFunction.EUCLIDEAN));
                w.addDocument(doc);
            }
            w.addDocument(new Document());
            w.commit();
            // fewer than twice as many vectors as projected dimensions, so the seeded projection
            writeSegments(w, dims, planted, new int[] { randomIntBetween(1, 2 * nDims - 1) });
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            assertThat("learned from a full sample", inputs.get(0).trainingSampleSize(), greaterThanOrEqualTo(fullSample));
            assertThat(inputs.get(1).kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
            w.deleteDocuments(new Term("deleted", "true"));
            w.commit();

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged, hasSize(1));
            assertThat(merged.get(0).id(), not(equalTo(inputs.get(0).id())));
            assertThat(merged.get(0).kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
        }
    }

    /**
     * A merge of segments written with different projected dimensions, as after the configuration changes, ignores the
     * matrices of the other shape, even of the input with the most vectors: here it reuses the full-sample matrix of the
     * configured shape, as all the vectors come from one distribution.
     */
    public void testMergeReusesProjectionOfConfiguredShape() throws IOException {
        int dims = 64;
        IvfSegmentConfig.AshConfig oldConfig = fixedFractionConfig(0.25f);
        IvfSegmentConfig.AshConfig newConfig = fixedFractionConfig(0.5f);
        int fullSample = newConfig.trainingFactor() * dims;
        int newShapeDocs = randomIntBetween(fullSample, 2 * fullSample);
        // the input of the other shape has more vectors, so that it would be selected if its shape were not checked
        int oldShapeDocs = newShapeDocs + randomIntBetween(1, fullSample);
        MixedShapeMerge merge = mergeMixedShapes(dims, oldConfig, oldShapeDocs, newConfig, newShapeDocs);
        for (AshProjectionMatrix input : merge.inputs()) {
            assertThat("learned from a full sample", input.trainingSampleSize(), greaterThanOrEqualTo(fullSample));
        }
        AshProjectionMatrix expected = merge.inputs().get(1);
        assertThat(merge.merged().id(), equalTo(expected.id()));
        assertThat(merge.merged().trainingSampleSize(), equalTo(expected.trainingSampleSize()));
        assertThat(merge.merged().wT(), equalTo(expected.wT()));
    }

    /**
     * As {@link #testMergeReusesProjectionOfConfiguredShape}, but without a full sample in either input, so that the merge
     * selects a matrix to warm-start from: it must not select the larger input's matrix, of the other shape, which it
     * could not refine, so it would fail. The merged matrix does not tell a warm start from training from scratch, so this
     * only checks that the merge succeeds and writes a new learned matrix of the configured shape.
     */
    public void testMergeWarmStartSkipsProjectionOfAnotherShape() throws IOException {
        int dims = 64;
        IvfSegmentConfig.AshConfig oldConfig = fixedFractionConfig(0.25f);
        IvfSegmentConfig.AshConfig newConfig = fixedFractionConfig(0.5f);
        int fullSample = newConfig.trainingFactor() * dims;
        // at least twice as many vectors as projected dimensions, so that each projection is learned
        int newShapeDocs = randomIntBetween(2 * newConfig.projectedDims(dims), fullSample - 2);
        // the input of the other shape has more vectors, so that it would be selected if its shape were not checked
        int oldShapeDocs = randomIntBetween(newShapeDocs + 1, fullSample - 1);
        MixedShapeMerge merge = mergeMixedShapes(dims, oldConfig, oldShapeDocs, newConfig, newShapeDocs);
        for (AshProjectionMatrix input : merge.inputs()) {
            assertThat("learned from less than a full sample", input.trainingSampleSize(), lessThan(fullSample));
        }
        assertThat(merge.merged().kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
        assertThat(merge.merged().id(), not(in(merge.inputs().stream().map(AshProjectionMatrix::id).toList())));
    }

    /** The projection matrices of the inputs of a merge, in segment order, and of the merged segment. */
    private record MixedShapeMerge(List<AshProjectionMatrix> inputs, AshProjectionMatrix merged) {}

    /**
     * Writes a segment of {@code oldShapeDocs} documents with {@code oldConfig}, then one of {@code newShapeDocs}
     * documents with {@code newConfig}, which project to different dimensions, both with vectors from one distribution
     * and learned projections, and merges them with {@code newConfig}.
     */
    private static MixedShapeMerge mergeMixedShapes(
        int dims,
        IvfSegmentConfig.AshConfig oldConfig,
        int oldShapeDocs,
        IvfSegmentConfig.AshConfig newConfig,
        int newShapeDocs
    ) throws IOException {
        int oldNDims = oldConfig.projectedDims(dims);
        int newNDims = newConfig.projectedDims(dims);
        assertThat(oldNDims, not(equalTo(newNDims)));
        assertThat(newNDims, lessThan(dims));
        float[] planted = plantedSubspace(dims);
        try (Directory dir = newDirectory()) {
            try (IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashFormat(AshConfigResolver.fixed(oldConfig))))) {
                writeSegments(w, dims, planted, new int[] { oldShapeDocs });
            }
            try (IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashFormat(AshConfigResolver.fixed(newConfig))))) {
                writeSegments(w, dims, planted, new int[] { newShapeDocs });
                List<AshProjectionMatrix> inputs = projectionMatrices(w);
                assertThat(inputs, hasSize(2));
                assertThat(inputs.get(0).nDims(), equalTo(oldNDims));
                assertThat(inputs.get(1).nDims(), equalTo(newNDims));
                for (AshProjectionMatrix input : inputs) {
                    assertThat(input.kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
                }

                w.forceMerge(1);
                List<AshProjectionMatrix> merged = projectionMatrices(w);
                assertThat(merged, hasSize(1));
                assertThat(merged.get(0).nDims(), equalTo(newNDims));
                return new MixedShapeMerge(inputs, merged.get(0));
            }
        }
    }

    /** The default configuration, but projecting to {@code projectedDimsFraction} of the dimensions. */
    private static IvfSegmentConfig.AshConfig fixedFractionConfig(float projectedDimsFraction) {
        return new IvfSegmentConfig.AshConfig(
            projectedDimsFraction,
            IvfSegmentConfig.AshConfig.DEFAULT_MAX_PROJECTED_DIMS,
            IvfSegmentConfig.AshConfig.DEFAULT_BITS_PER_DIM,
            IvfSegmentConfig.AshConfig.DEFAULT_QUERY_BITS_PER_DIM,
            IvfSegmentConfig.AshConfig.DEFAULT_TRAINING_ITERATIONS,
            IvfSegmentConfig.AshConfig.DEFAULT_TRAINING_FACTOR
        );
    }

    /**
     * Without dimensionality reduction, but with Procrustes iterations, W is a learned rotation of the whole space. Any
     * rotation retains all the energy, so the fit check cannot tell whether one suits the merged vectors, and merges
     * warm-start rather than reuse a W: the rotation is fitted to the merged vectors, with a new id.
     */
    public void testMergeWithoutDimensionalityReductionDoesNotReuseProjection() throws IOException {
        int dims = 64;
        IvfSegmentConfig.AshConfig config = new IvfSegmentConfig.AshConfig(
            1.0f,
            Integer.MAX_VALUE,
            IvfSegmentConfig.AshConfig.DEFAULT_BITS_PER_DIM,
            IvfSegmentConfig.AshConfig.DEFAULT_QUERY_BITS_PER_DIM,
            randomIntBetween(1, 3),
            IvfSegmentConfig.AshConfig.DEFAULT_TRAINING_FACTOR
        );
        assertThat(config.projectedDims(dims), equalTo(dims));
        assertThat(ESNextDiskASHVectorsWriter.inheritsProjection(config, dims), is(true));
        int fullSample = config.trainingFactor() * dims;
        int[] docsPerSegment = new int[] { randomIntBetween(fullSample, 2 * fullSample), randomIntBetween(fullSample, 2 * fullSample) };
        try (
            Directory dir = newDirectory();
            IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashFormat(AshConfigResolver.fixed(config))))
        ) {
            writeSegments(w, dims, plantedSubspace(dims), docsPerSegment);
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            for (AshProjectionMatrix input : inputs) {
                assertThat(input.kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
                assertThat("learned from a full sample", input.trainingSampleSize(), greaterThanOrEqualTo(fullSample));
            }

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged, hasSize(1));
            assertThat(merged.get(0).id(), not(in(inputs.stream().map(AshProjectionMatrix::id).toList())));
            assertThat(merged.get(0).kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
        }
    }

    /** A writer configuration that writes a segment per commit, and merges only when forced to. */
    private static IndexWriterConfig segmentPerCommitConfig(KnnVectorsFormat format) {
        IndexWriterConfig iwc = newIndexWriterConfig();
        iwc.setCodec(TestUtil.alwaysKnnVectorsFormat(format));
        iwc.setMergePolicy(newLogMergePolicy(100));
        iwc.setMaxBufferedDocs(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        iwc.setRAMBufferSizeMB(256);
        return iwc;
    }

    /** The dimensions of the subspaces {@link #plantedSubspace} draws. */
    private static final int PLANTED_RANK = 8;

    /**
     * A random subspace of a few dimensions for {@link #writeSegments} to draw vectors close to, see
     * {@link VectorTestUtils#plantedSubspace}. Vectors drawn close to one subspace come from one distribution, so that a W
     * learned from one segment's sample fits the others; on isotropic random vectors no subspace fits much better than
     * another, so a merge would never reuse W. Vectors drawn close to another subspace come from another distribution, as
     * after a shift in the indexed data.
     */
    private static float[] plantedSubspace(int dims) {
        return VectorTestUtils.plantedSubspace(random(), dims, PLANTED_RANK);
    }

    /**
     * Writes a segment per entry of {@code docsPerSegment}, with sequential {@code id}s and vectors close to the subspace
     * {@code planted} (see {@link #plantedSubspace}), and returns the id of each segment's first document.
     */
    private static int[] writeSegments(IndexWriter w, int dims, float[] planted, int[] docsPerSegment) throws IOException {
        int[] firstIds = new int[docsPerSegment.length];
        for (int s = 0; s < docsPerSegment.length; s++) {
            firstIds[s] = w.getDocStats().maxDoc;
            for (float[] vector : VectorTestUtils.plantedVectors(random(), dims, PLANTED_RANK, docsPerSegment[s], planted)) {
                Document doc = new Document();
                doc.add(new StringField("id", Integer.toString(w.getDocStats().maxDoc), Field.Store.NO));
                doc.add(new KnnFloatVectorField("f", vector, VectorSimilarityFunction.EUCLIDEAN));
                w.addDocument(doc);
            }
            w.commit();
        }
        return firstIds;
    }

    /** Returns the projection matrices of field {@code f} in the segments of {@code w}, in segment order. */
    private static List<AshProjectionMatrix> projectionMatrices(IndexWriter w) throws IOException {
        List<AshProjectionMatrix> matrices = new ArrayList<>();
        try (IndexReader reader = DirectoryReader.open(w)) {
            for (LeafReaderContext ctx : reader.leaves()) {
                LeafReader leafReader = ctx.reader();
                matrices.add(ashReader(leafReader, "f").getProjectionMatrix(leafReader.getFieldInfos().fieldInfo("f")));
            }
        }
        return matrices;
    }

    /**
     * Segments with fewer than twice as many vectors as projected dimensions use the seeded random projection: they store
     * only its seed, and share its id, and the query projection searches use, with every other such segment.
     * <p>
     * Searches project queries through a projection read back from the segment, which for a seeded segment is generated
     * again from its seed. Documents are queried with their own vectors, and each must be among its query's top hits,
     * which holds only if queries are projected as the documents were. A segment of at most as many documents as hits
     * returns them all, so only larger segments count, and one seeded segment is made large enough that a wrong
     * projection would pass by chance for all its queries with a probability of at most (10/40)^5, about 0.1%.
     */
    public void testSmallSegmentsShareTheSeededProjection() throws IOException {
        int dims = 64;
        int nDims = IvfSegmentConfig.AshConfig.defaults().projectedDims(dims);
        try (Directory dir = newDirectory()) {
            IndexWriterConfig iwc = segmentPerCommitConfig(ashTestFormat());
            int hits = 10;
            int queriesPerSegment = 5;
            int checkedSeededSize = 4 * hits;
            assertThat("a seeded segment can be large enough to check", 2 * nDims - 1, greaterThanOrEqualTo(checkedSeededSize));
            int smallSegments = randomIntBetween(2, 4);
            int[] docsPerSegment = new int[smallSegments + 1];
            docsPerSegment[0] = randomIntBetween(checkedSeededSize, 2 * nDims - 1);
            for (int s = 1; s < smallSegments; s++) {
                docsPerSegment[s] = randomIntBetween(1, 2 * nDims - 1);
            }
            docsPerSegment[smallSegments] = randomIntBetween(2 * nDims, 4 * nDims);
            List<float[][]> vectorsPerSegment = new ArrayList<>();
            try (IndexWriter w = new IndexWriter(dir, iwc)) {
                for (int docs : docsPerSegment) {
                    float[][] vectors = new float[docs][];
                    for (int i = 0; i < docs; i++) {
                        vectors[i] = VectorTestUtils.randomFloatVector(dims);
                        Document doc = new Document();
                        doc.add(new KnnFloatVectorField("f", vectors[i], VectorSimilarityFunction.EUCLIDEAN));
                        w.addDocument(doc);
                    }
                    vectorsPerSegment.add(vectors);
                    w.commit();
                }
            }
            try (IndexReader reader = DirectoryReader.open(dir)) {
                assertThat(reader.leaves(), hasSize(docsPerSegment.length));
                Set<UUID> seededIds = new HashSet<>();
                for (LeafReaderContext ctx : reader.leaves()) {
                    LeafReader leafReader = ctx.reader();
                    AshProjectionMatrix matrix = ashReader(leafReader, "f").getProjectionMatrix(leafReader.getFieldInfos().fieldInfo("f"));
                    boolean small = leafReader.maxDoc() < 2 * nDims;
                    assertThat(
                        "segment of " + leafReader.maxDoc() + " docs",
                        matrix.kind(),
                        equalTo(small ? AshProjectionMatrix.Kind.SEEDED : AshProjectionMatrix.Kind.LEARNED)
                    );
                    if (small) {
                        seededIds.add(matrix.id());
                    }
                    // the segment's documents are its commit's, in order
                    float[][] vectors = vectorsPerSegment.get(ctx.ord);
                    assertThat(leafReader.maxDoc(), equalTo(vectors.length));
                    List<Integer> targets = new ArrayList<>(IntStream.range(0, vectors.length).boxed().toList());
                    Collections.shuffle(targets, random());
                    for (int target : targets.subList(0, Math.min(queriesPerSegment, vectors.length))) {
                        TopDocs topDocs = leafReader.searchNearestVectors(
                            "f",
                            vectors[target],
                            hits,
                            AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
                            Integer.MAX_VALUE
                        );
                        if (vectors.length > hits) {
                            assertThat(
                                "a document is among the nearest hits of its own vector",
                                Arrays.stream(topDocs.scoreDocs).mapToInt(scoreDoc -> scoreDoc.doc).boxed().toList(),
                                hasItem(target)
                            );
                        } else {
                            assertThat(
                                "a segment of at most as many documents as hits returns them all",
                                topDocs.scoreDocs.length,
                                equalTo(vectors.length)
                            );
                        }
                    }
                }
                assertThat("the small segments share the seeded projection", seededIds, hasSize(1));
            }
        }
    }

    /**
     * Byte vectors are not ASH-encoded, but the writer still resolves the dims-derived configuration for them and
     * records its bits, on flush and on merge.
     */
    public void testDimsDerivedConfigWithByteVectors() throws IOException {
        Codec ashCodec = TestUtil.alwaysKnnVectorsFormat(ashDimsDerivedFormat());
        int dims = randomFrom(random().nextInt(64, 512), random().nextInt(512, 2049), 2049);
        var expected = IvfSegmentConfig.AshConfig.forDims(dims, null, IvfSegmentConfig.AshConfig.DEFAULT_QUERY_BITS_PER_DIM);
        try (Directory dir = newDirectory()) {
            IndexWriterConfig iwc = newIndexWriterConfig();
            iwc.setCodec(ashCodec);
            try (IndexWriter w = new IndexWriter(dir, iwc)) {
                int numDocs = random().nextInt(100, 200);
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    doc.add(new KnnByteVectorField("b", randomVector8(dims), VectorSimilarityFunction.EUCLIDEAN));
                    w.addDocument(doc);
                    if (rarely()) {
                        w.commit();
                    }
                }
                w.forceMerge(1);
                try (IndexReader reader = DirectoryReader.open(w)) {
                    LeafReader leafReader = getOnlyLeafReader(reader);
                    FieldInfo fieldInfo = leafReader.getFieldInfos().fieldInfo("b");
                    ESNextDiskASHVectorsReader ashReader = ashReader(leafReader, "b");
                    assertEquals(expected.bitsPerDim(), ashReader.getBitsPerDimForTest(fieldInfo));
                    assertNull(ashReader.getProjectionMatrix(fieldInfo));
                    ByteVectorValues values = leafReader.getByteVectorValues("b");
                    assertEquals(numDocs, values.size());
                    assertEquals(dims, values.dimension());
                    TopDocs topDocs = leafReader.searchNearestVectors(
                        "b",
                        randomVector8(dims),
                        10,
                        AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
                        Integer.MAX_VALUE
                    );
                    assertThat(topDocs.scoreDocs, arrayWithSize(Math.min(numDocs, 10)));
                }
            }
        }
    }

    static ESNextDiskASHVectorsReader ashReader(LeafReader leafReader, String field) {
        KnnVectorsReader vectorReader = ((CodecReader) leafReader).getVectorReader();
        if (vectorReader instanceof PerFieldKnnVectorsFormat.FieldsReader fieldsReader) {
            vectorReader = fieldsReader.getFieldReader(field);
        }
        assertThat(vectorReader, instanceOf(ESNextDiskASHVectorsReader.class));
        return (ESNextDiskASHVectorsReader) vectorReader;
    }

    /**
     * A sliced segment produced by a single flush is not clustered per slice ({@code numSlices == 0}) and is
     * searched over a doc id range. Plain Lucene {@link AcceptDocs} (as used by {@code CheckIndex}) carry no slice
     * information and must fall back to the whole segment, while an {@link ESAcceptDocs} without a slice ordinal
     * violates the reader contract and is rejected by assertion rather than silently searching a wrong range.
     */
    public void testSlicedFlushedSegmentWithoutSliceOrdinal() throws IOException {
        String sliceField = "_slice";
        String vectorField = "vector";
        int numDocs = random().nextInt(10, 200);
        int dimensions = random().nextInt(12, 128);
        ESNextDiskASHVectorsFormat localFormat = ashSlicedFormat(sliceField);
        IndexWriterConfig iwc = newIndexWriterConfig();
        SortField sliceSortField = new SortField(sliceField, SortField.Type.STRING, false, SortField.STRING_LAST);
        iwc.setIndexSort(new Sort(sliceSortField));
        iwc.setCodec(TestUtil.alwaysKnnVectorsFormat(localFormat));
        iwc.setMergePolicy(NoMergePolicy.INSTANCE);
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, iwc)) {
            for (int i = 0; i < numDocs; i++) {
                Document doc = new Document();
                doc.add(SortedDocValuesField.indexedField(sliceField, new BytesRef("" + random().nextInt(5))));
                doc.add(new KnnFloatVectorField(vectorField, randomUnitRangeVector(dimensions), VectorSimilarityFunction.EUCLIDEAN));
                w.addDocument(doc);
            }
            w.commit();
            try (IndexReader reader = DirectoryReader.open(w)) {
                for (LeafReaderContext context : reader.leaves()) {
                    LeafReader leafReader = context.reader();
                    KnnVectorsReader vectorReader = ((CodecReader) leafReader).getVectorReader();
                    if (vectorReader instanceof PerFieldKnnVectorsFormat.FieldsReader fieldsReader) {
                        vectorReader = fieldsReader.getFieldReader(vectorField);
                    }
                    assertThat(vectorReader, instanceOf(ESNextDiskASHVectorsReader.class));
                    // a flushed sliced segment is written as a single flat posting list
                    try (
                        IVFVectorsReader.CentroidData<?> centroidData = ((ESNextDiskASHVectorsReader) vectorReader).readCentroidData(
                            vectorField
                        )
                    ) {
                        assertThat(centroidData, notNullValue());
                        assertThat(centroidData.numCentroids(), equalTo(1));
                    }
                    float[] vector = randomUnitRangeVector(dimensions);
                    KnnCollector collector = new TopKnnCollector(leafReader.maxDoc(), Integer.MAX_VALUE);
                    leafReader.searchNearestVectors(vectorField, vector, collector, AcceptDocs.fromLiveDocs(null, leafReader.maxDoc()));
                    Set<Integer> docIds = new HashSet<>();
                    for (ScoreDoc scoreDoc : collector.topDocs().scoreDocs) {
                        docIds.add(scoreDoc.doc);
                    }
                    assertThat(docIds, hasSize(leafReader.maxDoc()));

                    // Call getPostingVisitor directly via a package-private test helper, bypassing the
                    // assertion in getNumberOfVectors, to test the fix in the numSlices==0 branch itself.
                    ESNextDiskASHVectorsReader ashReader = (ESNextDiskASHVectorsReader) vectorReader;
                    AssertionError error = expectThrows(
                        AssertionError.class,
                        () -> ashReader.getPostingVisitorForTest(vectorField, vector, new ESAcceptDocs.ESAcceptDocsAll())
                    );
                    assertThat(error.getMessage(), equalTo("sliced segment searched without a slice ordinal"));
                }
            }
        }
    }

    public void testSlicedIndexOneVectorPerSlice() throws IOException {
        String sliceField = "_slice";
        String vectorField = "vector";
        int slices = random().nextInt(2, 100);
        int dimensions = random().nextInt(12, 128);
        ESNextDiskASHVectorsFormat localFormat = ashSlicedFormat(sliceField);
        IndexWriterConfig iwc = newIndexWriterConfig();
        SortField sliceSortField = new SortField(sliceField, SortField.Type.STRING, false, SortField.STRING_LAST);
        iwc.setIndexSort(new Sort(sliceSortField));
        iwc.setCodec(TestUtil.alwaysKnnVectorsFormat(localFormat));
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, iwc)) {
            for (int slice = 0; slice < slices; slice++) {
                Document doc = new Document();
                doc.add(SortedDocValuesField.indexedField(sliceField, new BytesRef("" + slice)));
                doc.add(new KnnFloatVectorField(vectorField, randomUnitRangeVector(dimensions), VectorSimilarityFunction.EUCLIDEAN));
                w.addDocument(doc);
            }
            w.commit();
            w.forceMerge(1);
            try (IndexReader reader = DirectoryReader.open(w)) {
                assertEquals(1, reader.leaves().size());
                LeafReader leafReader = reader.leaves().get(0).reader();
                KnnVectorsReader vectorReader = ((CodecReader) leafReader).getVectorReader();
                if (vectorReader instanceof PerFieldKnnVectorsFormat.FieldsReader fieldsReader) {
                    vectorReader = fieldsReader.getFieldReader(vectorField);
                }
                assertThat(vectorReader, instanceOf(ESNextDiskASHVectorsReader.class));
                try (
                    IVFVectorsReader.CentroidData<?> centroidData = ((ESNextDiskASHVectorsReader) vectorReader).readCentroidData(
                        vectorField
                    )
                ) {
                    assertNotNull(centroidData);
                    assertThat(centroidData.numCentroids(), equalTo(1));
                    assertThat(centroidData.centroids().size(), equalTo(1));
                }
            }
        }
    }

    public void testSlicesDense() throws IOException {
        doTestSlices(() -> true, false);
    }

    public void testSlicesDenseWithFilter() throws IOException {
        doTestSlices(() -> true, true);
    }

    public void testSlicesSparse() throws IOException {
        int bound = random().nextInt(2, 50);
        doTestSlices(() -> random().nextInt(bound) == 0, false);
    }

    public void testSlicesSparseWithFilter() throws IOException {
        int bound = random().nextInt(2, 50);
        doTestSlices(() -> random().nextInt(bound) == 0, true);
    }

    private void doTestSlices(BooleanSupplier hasVectorSupplier, boolean applyFilter) throws IOException {
        String sliceField = "_slice";
        String filterField = "_filter";
        String filterValue = "match";
        String filterMiss = "miss";
        String docIdField = "_doc_id";
        String vectorField = "vector";
        ESNextDiskASHVectorsFormat localFormat = ashSlicedFormat(sliceField);
        int dimensions = random().nextInt(12, 128);
        int slices = random().nextInt(2, 50);
        int numDocs = random().nextInt(100, 5000);
        int[] docsPerSlice = new int[slices];
        int[] docsPerSliceFiltered = new int[slices];
        int[] docSlices = new int[numDocs];
        boolean[] docHasVector = new boolean[numDocs];
        boolean[] docFilterMatch = new boolean[numDocs];
        IndexWriterConfig iwc = newIndexWriterConfig();
        SortField sliceSortField = new SortField(sliceField, SortField.Type.STRING, false, SortField.STRING_LAST);
        iwc.setIndexSort(new Sort(sliceSortField));
        iwc.setCodec(TestUtil.alwaysKnnVectorsFormat(localFormat));
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, iwc)) {
            for (int i = 0; i < numDocs; i++) {
                int slice = random().nextInt(slices);
                Document doc = new Document();
                doc.add(SortedDocValuesField.indexedField(sliceField, new BytesRef("" + slice)));
                boolean filterMatch = random().nextBoolean();
                String filterText = filterMatch ? filterValue : filterMiss;
                doc.add(new StringField(filterField, filterText, Field.Store.NO));
                doc.add(new StoredField(filterField, new BytesRef(filterText)));
                doc.add(new StringField(docIdField, "doc_" + i, Field.Store.NO));
                boolean hasVector = hasVectorSupplier.getAsBoolean();
                if (hasVector) {
                    docsPerSlice[slice]++;
                    if (filterMatch) {
                        docsPerSliceFiltered[slice]++;
                    }
                    doc.add(new KnnFloatVectorField(vectorField, randomUnitRangeVector(dimensions), VectorSimilarityFunction.EUCLIDEAN));
                }
                doc.add(new StoredField(sliceField, new BytesRef("" + slice)));
                w.addDocument(doc);
                docSlices[i] = slice;
                docHasVector[i] = hasVector;
                docFilterMatch[i] = filterMatch;
            }
            w.commit();
            if (random().nextBoolean()) {
                int deleteCount = random().nextInt(0, Math.max(1, numDocs / 10));
                Set<Integer> docsToDelete = new HashSet<>();
                while (docsToDelete.size() < deleteCount) {
                    docsToDelete.add(random().nextInt(numDocs));
                }
                for (int docId : docsToDelete) {
                    if (docHasVector[docId]) {
                        docsPerSlice[docSlices[docId]]--;
                        if (docFilterMatch[docId]) {
                            docsPerSliceFiltered[docSlices[docId]]--;
                        }
                    }
                    w.deleteDocuments(new Term(docIdField, "doc_" + docId));
                }
                if (docsToDelete.isEmpty() == false) {
                    w.commit();
                }
            } else if (random().nextBoolean()) {
                w.forceMerge(1);
            }
            float[] vector = randomUnitRangeVector(dimensions);
            try (IndexReader reader = DirectoryReader.open(w)) {
                IndexSearcher searcher = new IndexSearcher(reader);
                Weight filterWeight = null;
                if (applyFilter) {
                    Query filterQuery = new TermQuery(new Term(filterField, filterValue));
                    filterWeight = filterQuery.createWeight(searcher, ScoreMode.COMPLETE_NO_SCORES, 1);
                }
                for (int slice = 0; slice < slices; slice++) {
                    int expectedDocs = applyFilter ? docsPerSliceFiltered[slice] : docsPerSlice[slice];
                    Query query = SortedDocValuesField.newSlowExactQuery(sliceField, new BytesRef("" + slice));
                    Weight weight = query.createWeight(searcher, ScoreMode.COMPLETE_NO_SCORES, 1);
                    TopDocs[] topDocsArray = new TopDocs[reader.leaves().size()];
                    for (int i = 0; i < reader.leaves().size(); i++) {
                        LeafReaderContext context = reader.leaves().get(i);
                        LeafReader leafReader = context.reader();

                        int ord = leafReader.getSortedDocValues(sliceField).lookupTerm(new BytesRef("" + slice));
                        if (ord < 0) {
                            topDocsArray[i] = TopDocsCollector.EMPTY_TOPDOCS;
                            continue;
                        }

                        ScorerSupplier scorerSupplier = weight.scorerSupplier(context);
                        DocIdSetIterator iterator = scorerSupplier.get(DocIdSetIterator.NO_MORE_DOCS).iterator();
                        int minDoc = iterator.nextDoc();
                        if (minDoc == DocIdSetIterator.NO_MORE_DOCS) {
                            assertEquals(0, expectedDocs);
                            continue;
                        }
                        int maxDoc = minDoc;
                        while (iterator.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                            maxDoc = iterator.docID();
                        }
                        ESAcceptDocs.SliceAcceptDocs sliceAcceptDocs = new SliceAcceptDocs(minDoc, maxDoc + 1);
                        Bits liveDocs = leafReader.getLiveDocs();
                        ESAcceptDocs acceptDocs;
                        if (applyFilter) {
                            ScorerSupplier filterSupplier = filterWeight.scorerSupplier(context);
                            if (filterSupplier == null) {
                                topDocsArray[i] = TopDocsCollector.EMPTY_TOPDOCS;
                                continue;
                            }
                            acceptDocs = new ESAcceptDocs.ScorerSupplierAcceptDocs(
                                () -> filterSupplier.get(Long.MAX_VALUE).iterator(),
                                filterSupplier::cost,
                                liveDocs,
                                leafReader.maxDoc(),
                                ord,
                                () -> sliceAcceptDocs
                            );
                        } else if (liveDocs == null) {
                            acceptDocs = new ESAcceptDocs.ESAcceptDocsAll(ord, () -> sliceAcceptDocs);
                        } else {
                            acceptDocs = new ESAcceptDocs.BitsAcceptDocs(liveDocs, leafReader.maxDoc(), ord, () -> sliceAcceptDocs);
                        }

                        // we might collect the same document twice because of soar assignments
                        KnnCollector collector = new TopKnnCollector(2 * Math.max(1, expectedDocs), Integer.MAX_VALUE);
                        weight.scorer(context);
                        leafReader.searchNearestVectors(vectorField, vector, collector, acceptDocs);
                        TopDocs leafTopDocs = collector.topDocs();
                        ScoreDoc[] adjusted = new ScoreDoc[leafTopDocs.scoreDocs.length];
                        for (int docIndex = 0; docIndex < leafTopDocs.scoreDocs.length; docIndex++) {
                            ScoreDoc scoreDoc = leafTopDocs.scoreDocs[docIndex];
                            adjusted[docIndex] = new ScoreDoc(scoreDoc.doc + context.docBase, scoreDoc.score);
                        }
                        topDocsArray[i] = new TopDocs(leafTopDocs.totalHits, adjusted);
                    }
                    TopDocs topDocs = TopDocs.merge(2 * expectedDocs, topDocsArray);
                    Set<Integer> uniqueDocIds = new HashSet<>();
                    for (int i = 0; i < topDocs.scoreDocs.length; i++) {
                        uniqueDocIds.add(topDocs.scoreDocs[i].doc);
                        Document document = reader.storedFields().document(topDocs.scoreDocs[i].doc);
                        assertThat(document.getField(sliceField).binaryValue().utf8ToString(), equalTo("" + slice));
                        if (applyFilter) {
                            assertThat(document.getField(filterField).binaryValue().utf8ToString(), equalTo(filterValue));
                        }
                    }
                    assertThat(uniqueDocIds, hasSize(expectedDocs));
                }
            }
        }
    }

    private static float[] randomUnitRangeVector(int dims) {
        float[] v = new float[dims];
        for (int i = 0; i < dims; i++) {
            v[i] = random().nextFloat() * 2 - 1;
        }
        return v;
    }

    private static ESNextDiskASHVectorsFormat ashTestFormat() {
        return new ESNextDiskASHVectorsFormat(
            MIN_VECTORS_PER_CLUSTER,
            ESNextDiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
            null
        );
    }

    private static ESNextDiskASHVectorsFormat ashDimsDerivedFormat() {
        return ashDimsDerivedFormat(null);
    }

    private static ESNextDiskASHVectorsFormat ashDimsDerivedFormat(Integer bits) {
        return ashFormat(AshConfigResolver.dimsDerived(bits, IvfSegmentConfig.AshConfig.DEFAULT_QUERY_BITS_PER_DIM));
    }

    /** An ASH format resolving each field's configuration with {@code resolver}, otherwise with the test defaults. */
    private static ESNextDiskASHVectorsFormat ashFormat(AshConfigResolver resolver) {
        return new ESNextDiskASHVectorsFormat(
            resolver,
            MIN_VECTORS_PER_CLUSTER,
            ESNextDiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
            DenseVectorFieldMapper.ElementType.FLOAT,
            false,
            null,
            1,
            null,
            -1,
            null,
            IvfFlushConfigSource.empty(),
            IvfMergeConfigResolver.useCodecDefault(),
            false
        );
    }

    private static ESNextDiskASHVectorsFormat ashSlicedFormat(String sliceField) {
        return new ESNextDiskASHVectorsFormat(
            MIN_VECTORS_PER_CLUSTER,
            ESNextDiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
            sliceField
        );
    }
}
