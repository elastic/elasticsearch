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
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.index.codec.vectors.ESBaseKnnVectorsFormatTestCase;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.ash.AshCodeLayout;
import org.elasticsearch.index.codec.vectors.ash.AshProjectionMatrix;
import org.elasticsearch.index.codec.vectors.diskbbq.AshConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfFlushConfigSource;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfMergeConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.store.ShardCodecStateDirectory;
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
import static org.elasticsearch.test.hamcrest.OptionalMatchers.isEmpty;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.allOf;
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
import static org.hamcrest.Matchers.lessThanOrEqualTo;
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
                format = ashFormat(
                    AshConfigResolver.fixed(randomBitsConfig()),
                    vectorPerCluster,
                    random().nextInt(MIN_CENTROIDS_PER_PARENT_CLUSTER, MAX_CENTROIDS_PER_PARENT_CLUSTER),
                    ESNextDiskASHVectorsFormat.defaultFlatThreshold(vectorPerCluster),
                    null
                );
            } else {
                // run with low numbers to force many clusters with parents
                int vectorPerCluster = random().nextInt(MIN_VECTORS_PER_CLUSTER, 2 * MIN_VECTORS_PER_CLUSTER);
                format = ashFormat(
                    AshConfigResolver.fixed(randomBitsConfig()),
                    vectorPerCluster,
                    random().nextInt(MIN_CENTROIDS_PER_PARENT_CLUSTER, MAX_CENTROIDS_PER_PARENT_CLUSTER),
                    ESNextDiskASHVectorsFormat.defaultFlatThreshold(vectorPerCluster),
                    null
                );
            }
        }
        return TestUtil.alwaysKnnVectorsFormat(format);
    }

    /** The default configuration with any of the supported bit widths, so the suite covers both code layouts. */
    private static IvfSegmentConfig.AshConfig randomBitsConfig() {
        return IvfSegmentConfig.AshConfig.of(
            randomFrom(AshCodeLayout.supportedBits()),
            IvfSegmentConfig.AshConfig.DEFAULT_PROJECTED_DIMS_FRACTION,
            IvfSegmentConfig.AshConfig.DEFAULT_MAX_PROJECTED_DIMS
        );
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
                    var expected = IvfSegmentConfig.AshConfig.forDims(dims, null);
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
        int newBits = randomFrom(1, 4);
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
                        IvfSegmentConfig.AshConfig.forDims(dims, null).projectedDims(dims),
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

    /** The dimensions of the vectors the merge tests index with {@link #ashTestFormat}. */
    private static final int MERGE_DIMS = 64;
    /** The sample a merge learns W from at {@link #MERGE_DIMS}, which an input W needs to be reused. */
    private static final int FULL_SAMPLE = IvfSegmentConfig.AshConfig.defaults().trainingFactor() * MERGE_DIMS;
    /** The fewest vectors a segment learns W from at {@link #MERGE_DIMS}, rather than use the seeded projection. */
    private static final int MIN_LEARNED = 2 * IvfSegmentConfig.AshConfig.defaults().projectedDims(MERGE_DIMS);

    private static void assertLearned(AshProjectionMatrix matrix, boolean fromFullSample) {
        assertThat(matrix.kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
        assertThat("learned from a full sample", matrix.trainingSampleSize() >= FULL_SAMPLE, is(fromFullSample));
    }

    private static List<UUID> ids(List<AshProjectionMatrix> matrices) {
        return matrices.stream().map(AshProjectionMatrix::id).toList();
    }

    /** A merge reuses as-is the full-sample W of the input with the most live vectors, whichever input comes first. */
    public void testMergeReusesFullSampleProjectionOfMostLiveVectors() throws IOException {
        // without deletes, then deleting most of the larger input, which leaves the smaller one the most live vectors
        for (boolean deleteMostOfLarger : new boolean[] { false, true }) {
            int smaller = randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE);
            int larger = smaller + randomIntBetween(1, FULL_SAMPLE);
            boolean largerFirst = random().nextBoolean();
            try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashTestFormat()))) {
                int[] docs = largerFirst ? new int[] { larger, smaller } : new int[] { smaller, larger };
                int[] firstIds = writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), docs);
                List<AshProjectionMatrix> inputs = projectionMatrices(w);
                assertThat(inputs, hasSize(2));
                inputs.forEach(input -> assertLearned(input, true));
                assertThat(inputs.get(0).id(), not(equalTo(inputs.get(1).id())));
                int largerIndex = largerFirst ? 0 : 1;
                if (deleteMostOfLarger) {
                    // leaving it fewer live vectors than the smaller input
                    for (int i = 0; i < larger - smaller / 2; i++) {
                        w.deleteDocuments(new Term("id", Integer.toString(firstIds[largerIndex] + i)));
                    }
                    w.commit();
                }
                AshProjectionMatrix expected = inputs.get(deleteMostOfLarger ? 1 - largerIndex : largerIndex);

                w.forceMerge(1);
                List<AshProjectionMatrix> merged = projectionMatrices(w);
                assertThat(merged, hasSize(1));
                assertThat(merged.get(0).id(), equalTo(expected.id()));
                assertThat(merged.get(0).trainingSampleSize(), equalTo(expected.trainingSampleSize()));
                assertThat(merged.get(0).wT(), equalTo(expected.wT()));
            }
        }
    }

    /** A merge learns a new W when the input W does not fit the merged vectors, as after the indexed data shifts. */
    public void testMergeReplacesProjectionThatDoesNotFitMergedVectors() throws IOException {
        int smaller = randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE);
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashTestFormat()))) {
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), new int[] { smaller + randomIntBetween(1, FULL_SAMPLE) });
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), new int[] { smaller });
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            inputs.forEach(input -> assertLearned(input, true));

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged, hasSize(1));
            assertThat(merged.get(0).id(), not(in(ids(inputs))));
            assertLearned(merged.get(0), true);
        }
    }

    /** Without a full-sample input W, a merge warm-starts a new W, learned from the merged sample. */
    public void testMergeWarmStartsWithoutFullSampleProjection() throws IOException {
        int[] docs = new int[] { randomIntBetween(MIN_LEARNED, FULL_SAMPLE - 1), randomIntBetween(MIN_LEARNED, FULL_SAMPLE - 1) };
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashTestFormat()))) {
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), docs);
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            inputs.forEach(input -> assertLearned(input, false));

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged, hasSize(1));
            assertThat(merged.get(0).id(), not(in(ids(inputs))));
            assertThat(merged.get(0).trainingSampleSize(), equalTo(Math.min(FULL_SAMPLE, docs[0] + docs[1])));
        }
    }

    /**
     * Flushes sample with the flush training factor and merges with the merge one: with a merge factor below the flush
     * factor, a flush learns from more vectors than a merge sample, and a warm-starting merge caps its sample.
     */
    public void testFlushAndMergeUseTheirOwnTrainingFactors() throws IOException {
        int mergeFactor = 5;
        IvfSegmentConfig.AshConfig config = new IvfSegmentConfig.AshConfig(
            IvfSegmentConfig.AshConfig.DEFAULT_PROJECTED_DIMS_FRACTION,
            IvfSegmentConfig.AshConfig.DEFAULT_MAX_PROJECTED_DIMS,
            IvfSegmentConfig.AshConfig.DEFAULT_BITS_PER_DIM,
            0,
            mergeFactor
        );
        assertThat("the factors differ", config.flushTrainingFactor(), greaterThan(mergeFactor));
        int mergeSample = mergeFactor * MERGE_DIMS;
        int flushSample = config.flushTrainingFactor() * MERGE_DIMS;
        // enough vectors to learn W, fewer than a merge sample each, more than one together
        int minDocs = Math.max(MIN_LEARNED, mergeSample / 2 + 1);
        int[] docs = new int[] { randomIntBetween(minDocs, mergeSample - 1), randomIntBetween(minDocs, mergeSample - 1) };
        ESNextDiskASHVectorsFormat format = ashFormat(AshConfigResolver.fixed(config));
        // in an index of its own, as a segment with a full merge sample would be reused by the merge below
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(format))) {
            int flushed = randomIntBetween(mergeSample + 1, flushSample - 1);
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), new int[] { flushed });
            assertThat("a flush samples with the flush factor", projectionMatrices(w).get(0).trainingSampleSize(), equalTo(flushed));
        }
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(format))) {
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), docs);
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            for (int s = 0; s < inputs.size(); s++) {
                assertThat("a flush learns from all its vectors", inputs.get(s).trainingSampleSize(), equalTo(docs[s]));
            }

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged.get(0).id(), not(in(ids(inputs))));
            assertThat("a merge caps its sample at the merge factor", merged.get(0).trainingSampleSize(), equalTo(mergeSample));
        }
    }

    /**
     * An input whose vectors are all deleted, kept in the merge by a document without a vector, doesn't decide W: here the
     * merge has too few vectors left to learn W, so it uses the seeded projection rather than that input's W.
     */
    public void testMergeIgnoresProjectionOfSegmentWithoutLiveVectors() throws IOException {
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashTestFormat()))) {
            float[] planted = plantedSubspace(MERGE_DIMS);
            int deletedDocs = randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE);
            for (float[] vector : VectorTestUtils.plantedVectors(random(), MERGE_DIMS, PLANTED_RANK, deletedDocs, planted)) {
                Document doc = new Document();
                doc.add(new StringField("deleted", "true", Field.Store.NO));
                doc.add(new KnnFloatVectorField("f", vector, VectorSimilarityFunction.EUCLIDEAN));
                w.addDocument(doc);
            }
            w.addDocument(new Document());
            w.commit();
            writeSegments(w, MERGE_DIMS, planted, new int[] { randomIntBetween(1, MIN_LEARNED - 1) });
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            assertLearned(inputs.get(0), true);
            assertThat(inputs.get(1).kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
            w.deleteDocuments(new Term("deleted", "true"));
            w.commit();

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged, hasSize(1));
            assertThat(merged.get(0).kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
        }
    }

    /**
     * A merge of inputs with different projected dimensions, as after the configuration changes, ignores W of the other
     * shape, though its input has more vectors: it reuses the configured shape's full-sample W, or without full samples
     * warm-starts. The output can't tell a warm start from training, so then it only checks that the merge succeeds.
     */
    public void testMergeSkipsProjectionOfAnotherShape() throws IOException {
        IvfSegmentConfig.AshConfig oldConfig = fixedFractionConfig(0.25f);
        IvfSegmentConfig.AshConfig newConfig = fixedFractionConfig(0.5f);
        int newNDims = newConfig.projectedDims(MERGE_DIMS);
        assertThat(oldConfig.projectedDims(MERGE_DIMS), not(equalTo(newNDims)));
        for (boolean fullSamples : new boolean[] { true, false }) {
            int newShapeDocs = fullSamples
                ? randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE)
                : randomIntBetween(MIN_LEARNED, FULL_SAMPLE - 2);
            int oldShapeDocs = fullSamples
                ? newShapeDocs + randomIntBetween(1, FULL_SAMPLE)
                : randomIntBetween(newShapeDocs + 1, FULL_SAMPLE - 1);
            float[] planted = plantedSubspace(MERGE_DIMS);
            try (Directory dir = newDirectory()) {
                try (IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashFormat(AshConfigResolver.fixed(oldConfig))))) {
                    writeSegments(w, MERGE_DIMS, planted, new int[] { oldShapeDocs });
                }
                try (IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashFormat(AshConfigResolver.fixed(newConfig))))) {
                    writeSegments(w, MERGE_DIMS, planted, new int[] { newShapeDocs });
                    List<AshProjectionMatrix> inputs = projectionMatrices(w);
                    assertThat(inputs, hasSize(2));
                    inputs.forEach(input -> assertLearned(input, fullSamples));
                    assertThat(inputs.get(1).nDims(), equalTo(newNDims));

                    w.forceMerge(1);
                    AshProjectionMatrix merged = projectionMatrices(w).get(0);
                    assertThat(merged.nDims(), equalTo(newNDims));
                    if (fullSamples) {
                        assertThat(merged.id(), equalTo(inputs.get(1).id()));
                        assertThat(merged.wT(), equalTo(inputs.get(1).wT()));
                    } else {
                        // learned, not the seeded projection, which would also have the configured shape and a new id
                        assertThat(merged.kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
                        assertThat(merged.id(), not(in(ids(inputs))));
                    }
                }
            }
        }
    }

    /** The default configuration, but projecting to {@code projectedDimsFraction} of the dimensions. */
    private static IvfSegmentConfig.AshConfig fixedFractionConfig(float projectedDimsFraction) {
        return new IvfSegmentConfig.AshConfig(
            projectedDimsFraction,
            IvfSegmentConfig.AshConfig.DEFAULT_MAX_PROJECTED_DIMS,
            IvfSegmentConfig.AshConfig.DEFAULT_BITS_PER_DIM,
            IvfSegmentConfig.AshConfig.DEFAULT_TRAINING_ITERATIONS,
            IvfSegmentConfig.AshConfig.DEFAULT_TRAINING_FACTOR
        );
    }

    /** Without dimensionality reduction, but with Procrustes iterations, a merge never reuses an input's rotation. */
    public void testMergeWithoutDimensionalityReductionDoesNotReuseProjection() throws IOException {
        IvfSegmentConfig.AshConfig config = new IvfSegmentConfig.AshConfig(
            1.0f,
            Integer.MAX_VALUE,
            IvfSegmentConfig.AshConfig.DEFAULT_BITS_PER_DIM,
            randomIntBetween(1, 3),
            IvfSegmentConfig.AshConfig.DEFAULT_TRAINING_FACTOR
        );
        assertThat(config.projectedDims(MERGE_DIMS), equalTo(MERGE_DIMS));
        int[] docs = new int[] { randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE), randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE) };
        try (
            Directory dir = newDirectory();
            IndexWriter w = new IndexWriter(dir, segmentPerCommitConfig(ashFormat(AshConfigResolver.fixed(config))))
        ) {
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), docs);
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            assertThat(inputs, hasSize(2));
            inputs.forEach(input -> assertLearned(input, true));

            w.forceMerge(1);
            List<AshProjectionMatrix> merged = projectionMatrices(w);
            assertThat(merged.get(0).id(), not(in(ids(inputs))));
            assertThat(merged.get(0).kind(), equalTo(AshProjectionMatrix.Kind.LEARNED));
        }
    }

    public void testShardAccountsForLoadedQueryProjections() throws IOException {
        try (Directory raw = newDirectory(); IndexWriter w = shardWriter(raw)) {
            int[] docs = { MIN_LEARNED - 1, MIN_LEARNED - 1, FULL_SAMPLE, FULL_SAMPLE };
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), docs);
            Directory dir = w.getDirectory();
            long before;
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertThat(reader.leaves(), hasSize(docs.length));
                before = ShardCodecStateDirectory.ramBytesUsed(dir);
                long oneProjection = 0;
                // The first two segments share a seeded object. The others decode separate copies of the same learned W.
                int[] expectedCopies = { 1, 1, 2, 3 };
                for (LeafReaderContext ctx : reader.leaves()) {
                    LeafReader leaf = ctx.reader();
                    float[] target = VectorTestUtils.randomFloatVector(MERGE_DIMS);
                    for (int i = 0; i < 2; i++) {
                        leaf.searchNearestVectors(
                            "f",
                            target,
                            1,
                            AcceptDocs.fromLiveDocs(leaf.getLiveDocs(), leaf.maxDoc()),
                            Integer.MAX_VALUE
                        );
                        long loaded = ShardCodecStateDirectory.ramBytesUsed(dir) - before;
                        if (ctx.ord == 0 && i == 0) {
                            oneProjection = loaded;
                            int nDims = IvfSegmentConfig.AshConfig.defaults().projectedDims(MERGE_DIMS);
                            assertThat(oneProjection, greaterThan((long) nDims * (MERGE_DIMS + Float.BYTES)));
                        }
                        assertEquals(oneProjection * expectedCopies[ctx.ord], loaded);
                    }
                }
                assertEquals(
                    ESNextDiskASHVectorsReader.projectionMatrixId(reader.leaves().get(2).reader(), "f").orElseThrow(),
                    ESNextDiskASHVectorsReader.projectionMatrixId(reader.leaves().get(3).reader(), "f").orElseThrow()
                );
            }
            assertEquals(before, ShardCodecStateDirectory.ramBytesUsed(dir));
        }
    }

    /** A writer over a shard directory, see {@link #shardDirectory}, writing a segment per commit. */
    private static IndexWriter shardWriter(Directory raw) throws IOException {
        return new IndexWriter(shardDirectory(raw), segmentPerCommitConfig(ashTestFormat()));
    }

    /**
     * Flushes learn their own W until one learns it from a full sample; later flushes then use it, keeping its id, except
     * one too small to learn W from, and a merge of them keeps it.
     */
    public void testShardSegmentsShareFullSampleProjection() throws IOException {
        int[] docs = new int[] {
            randomIntBetween(MIN_LEARNED, FULL_SAMPLE - 1),
            randomIntBetween(MIN_LEARNED, FULL_SAMPLE - 1),
            randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE),
            randomIntBetween(MIN_LEARNED, 2 * FULL_SAMPLE),
            randomIntBetween(1, MIN_LEARNED - 1) };
        try (Directory raw = newDirectory(); IndexWriter w = shardWriter(raw)) {
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), docs);
            List<AshProjectionMatrix> segments = projectionMatrices(w);
            assertThat(segments, hasSize(docs.length));
            assertLearned(segments.get(0), false);
            assertLearned(segments.get(1), false);
            assertThat("each learns its own", segments.get(0).id(), not(equalTo(segments.get(1).id())));
            AshProjectionMatrix shared = segments.get(2);
            assertLearned(shared, true);
            assertThat(shared.id(), not(in(ids(segments.subList(0, 2)))));
            assertThat(segments.get(3).id(), equalTo(shared.id()));
            assertThat(segments.get(3).wT(), equalTo(shared.wT()));
            assertThat("too small to learn W from", segments.get(4).kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));

            w.forceMerge(1);
            assertThat(projectionMatrices(w).get(0).id(), equalTo(shared.id()));
        }
    }

    /**
     * Flushes too small to learn W from a full sample train as without the sum of their samples, even the one that completes
     * it; the next merge learns W from the sum, and it becomes the shared W, which later flushes and merges use. The sum
     * starts with the first flush that learns its own W: the flushes before it don't add to it.
     */
    public void testMergeLearnsTheSharedProjectionFromSmallFlushes() throws IOException {
        int nDims = IvfSegmentConfig.AshConfig.defaults().projectedDims(MERGE_DIMS);
        for (boolean seededLast : new boolean[] { true, false }) {
            float[] planted = plantedSubspace(MERGE_DIMS);
            try (Directory raw = newDirectory(); IndexWriter w = shardWriter(raw)) {
                AshProjectionRegistry registry = AshProjectionRegistry.of(w.getDirectory());
                List<Integer> docs = new ArrayList<>();
                int before = randomIntBetween(0, 2);
                for (int i = 0; i < before; i++) {
                    docs.add(randomIntBetween(MIN_LEARNED / 2, MIN_LEARNED - 1));
                }
                // starts the sum
                docs.add(randomIntBetween(MIN_LEARNED, FULL_SAMPLE / 2));
                int flushed = docs.getLast();
                while (flushed <= FULL_SAMPLE - MIN_LEARNED) {
                    docs.add(randomIntBetween(MIN_LEARNED / 2, MIN_LEARNED - 1));
                    flushed += docs.getLast();
                }
                // completes the full sample
                docs.add(
                    seededLast ? randomIntBetween(FULL_SAMPLE - flushed, MIN_LEARNED - 1) : randomIntBetween(MIN_LEARNED, FULL_SAMPLE - 1)
                );
                flushed += docs.getLast();
                writeSegments(w, MERGE_DIMS, planted, docs.stream().mapToInt(Integer::intValue).toArray());
                assertThat("no flush learns W from the sum", registry.shared("f", MERGE_DIMS, nDims), isEmpty());
                List<AshProjectionMatrix> segments = projectionMatrices(w);
                assertLearned(segments.get(before), false);
                segments.subList(0, before).forEach(s -> assertThat(s.kind(), equalTo(AshProjectionMatrix.Kind.SEEDED)));
                segments.subList(before + 1, docs.size() - 1).forEach(s -> assertThat(s.kind(), equalTo(AshProjectionMatrix.Kind.SEEDED)));
                if (seededLast) {
                    assertThat(segments.getLast().kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
                } else {
                    assertLearned(segments.getLast(), false);
                }

                w.forceMerge(1);
                AshProjectionMatrix shared = registry.shared("f", MERGE_DIMS, nDims).orElseThrow();
                assertLearned(shared, true);
                // a last flush that learns its own W adds its matrix, completing the sum without the rows still buffered
                // a range: the exact count depends on the rows buffered then, see SecondMomentAccumulatorTests for exact counts
                assertThat(
                    "learned from the flushes from the first that learns its own W",
                    shared.trainingSampleSize(),
                    seededLast ? equalTo(flushed) : allOf(greaterThanOrEqualTo(FULL_SAMPLE), lessThanOrEqualTo(flushed))
                );
                assertThat(projectionMatrices(w).getFirst().id(), equalTo(shared.id()));

                writeSegments(w, MERGE_DIMS, planted, new int[] { randomIntBetween(MIN_LEARNED, FULL_SAMPLE - 1) });
                assertThat(projectionMatrices(w).getLast().id(), equalTo(shared.id()));
                w.forceMerge(1);
                assertThat(projectionMatrices(w).getFirst().id(), equalTo(shared.id()));
            }
        }
    }

    /**
     * Flushes all too small to learn W from never start the sum of their samples, so the registry holds nothing for the
     * field and they use the seeded projection, as do merges too small to learn W from.
     */
    public void testSmallFlushesAloneDoNotSumTheirSamples() throws IOException {
        int nDims = IvfSegmentConfig.AshConfig.defaults().projectedDims(MERGE_DIMS);
        int[] docs = new int[randomIntBetween(FULL_SAMPLE / (MIN_LEARNED - 1) + 1, FULL_SAMPLE / (MIN_LEARNED / 2) + 1)];
        for (int i = 0; i < docs.length; i++) {
            docs[i] = randomIntBetween(1, MIN_LEARNED - 1);
        }
        try (Directory raw = newDirectory(); IndexWriter w = shardWriter(raw)) {
            AshProjectionRegistry registry = AshProjectionRegistry.of(w.getDirectory());
            long emptyRegistryBytes = registry.ramBytesUsed();
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), docs);
            projectionMatrices(w).forEach(s -> assertThat(s.kind(), equalTo(AshProjectionMatrix.Kind.SEEDED)));
            assertThat("no accumulator", registry.ramBytesUsed(), equalTo(emptyRegistryBytes));
            assertThat(registry.startedAccumulator("f"), isEmpty());
            assertThat(registry.shared("f", MERGE_DIMS, nDims), isEmpty());
        }
    }

    /**
     * Flushes covering a full sample together don't sum their samples for a merge to learn W from without dimensionality
     * reduction, where W is the seeded rotation, nor with Procrustes iterations, which need the vectors.
     */
    public void testFlushesLearnTogetherOnlyWithDimensionalityReductionAndWithoutProcrustes() throws IOException {
        for (boolean reduced : new boolean[] { true, false }) {
            IvfSegmentConfig.AshConfig config = new IvfSegmentConfig.AshConfig(
                reduced ? IvfSegmentConfig.AshConfig.DEFAULT_PROJECTED_DIMS_FRACTION : 1.0f,
                Integer.MAX_VALUE,
                IvfSegmentConfig.AshConfig.DEFAULT_BITS_PER_DIM,
                reduced ? randomIntBetween(1, 3) : 0,
                IvfSegmentConfig.AshConfig.DEFAULT_TRAINING_FACTOR
            );
            int[] docs = new int[] {
                randomIntBetween(FULL_SAMPLE / 2, FULL_SAMPLE - 1),
                randomIntBetween(FULL_SAMPLE / 2, FULL_SAMPLE - 1) };
            try (
                Directory raw = newDirectory();
                IndexWriter w = new IndexWriter(shardDirectory(raw), segmentPerCommitConfig(ashFormat(AshConfigResolver.fixed(config))))
            ) {
                AshProjectionRegistry registry = AshProjectionRegistry.of(w.getDirectory());
                long emptyRegistryBytes = registry.ramBytesUsed();
                writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), docs);
                for (AshProjectionMatrix segment : projectionMatrices(w)) {
                    if (reduced) {
                        assertLearned(segment, false);
                    } else {
                        assertThat(segment.kind(), equalTo(AshProjectionMatrix.Kind.SEEDED));
                    }
                }
                assertThat(registry.shared("f", MERGE_DIMS, config.projectedDims(MERGE_DIMS)), isEmpty());
                assertThat("no accumulator", registry.ramBytesUsed(), equalTo(emptyRegistryBytes));
            }
        }
    }

    /** A merge reuses the shard's shared W even when no input uses it, as its segment was deleted. */
    public void testMergeUsesSharedProjectionOfNoInput() throws IOException {
        int sharedDocs = randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE);
        int[] docs = new int[] {
            randomIntBetween(MIN_LEARNED, FULL_SAMPLE - 1),
            randomIntBetween(MIN_LEARNED, FULL_SAMPLE - 1),
            sharedDocs };
        try (Directory raw = newDirectory(); IndexWriter w = shardWriter(raw)) {
            int[] firstIds = writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), docs);
            List<AshProjectionMatrix> segments = projectionMatrices(w);
            AshProjectionMatrix shared = segments.get(2);
            assertLearned(shared, true);
            assertLearned(segments.get(0), false);
            assertLearned(segments.get(1), false);
            for (int i = 0; i < sharedDocs; i++) {
                w.deleteDocuments(new Term("id", Integer.toString(firstIds[2] + i)));
            }
            w.commit();
            assertThat("the segment using the shared W is gone", projectionMatrices(w), hasSize(2));

            w.forceMerge(1);
            assertThat(projectionMatrices(w).get(0).id(), equalTo(shared.id()));
        }
    }

    /**
     * A flush whose vectors the shared W doesn't fit, as after a shift, learns its own W, which replaces the shared W for
     * later flushes. What a W from a partial sample does is the registry's rule, see {@link AshProjectionRegistryTests}.
     */
    public void testFlushReplacesSharedProjectionThatDoesNotFit() throws IOException {
        float[] shifted = plantedSubspace(MERGE_DIMS);
        try (Directory raw = newDirectory(); IndexWriter w = shardWriter(raw)) {
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), new int[] { randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE) });
            writeSegments(
                w,
                MERGE_DIMS,
                shifted,
                new int[] { randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE), randomIntBetween(MIN_LEARNED, 2 * FULL_SAMPLE) }
            );
            List<AshProjectionMatrix> segments = projectionMatrices(w);
            assertThat(segments, hasSize(3));
            assertLearned(segments.get(0), true);
            assertThat("does not fit the shifted vectors", segments.get(1).id(), not(equalTo(segments.get(0).id())));
            assertLearned(segments.get(1), true);
            assertThat(segments.get(2).id(), equalTo(segments.get(1).id()));
        }
    }

    /**
     * As {@link #testFlushReplacesSharedProjectionThatDoesNotFit}, for a merge: the vectors after the shift are flushed in
     * segments too small to learn W, which use the seeded projection without checking the shared W.
     */
    public void testMergeReplacesSharedProjectionThatDoesNotFit() throws IOException {
        float[] shifted = plantedSubspace(MERGE_DIMS);
        try (Directory raw = newDirectory(); IndexWriter w = shardWriter(raw)) {
            int sharedDocs = randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE);
            writeSegments(w, MERGE_DIMS, plantedSubspace(MERGE_DIMS), new int[] { sharedDocs });
            // as many vectors after the shift as before it
            int[] tinySegments = new int[sharedDocs / (MIN_LEARNED - 1) + 1];
            Arrays.fill(tinySegments, MIN_LEARNED - 1);
            writeSegments(w, MERGE_DIMS, shifted, tinySegments);
            List<AshProjectionMatrix> inputs = projectionMatrices(w);
            AshProjectionMatrix shared = inputs.get(0);
            assertLearned(shared, true);
            inputs.subList(1, inputs.size()).forEach(tiny -> assertThat(tiny.kind(), equalTo(AshProjectionMatrix.Kind.SEEDED)));

            w.forceMerge(1);
            AshProjectionMatrix merged = projectionMatrices(w).get(0);
            assertThat(merged.id(), not(equalTo(shared.id())));
            assertLearned(merged, true);

            writeSegments(w, MERGE_DIMS, shifted, new int[] { randomIntBetween(MIN_LEARNED, 2 * FULL_SAMPLE) });
            assertThat(projectionMatrices(w).get(1).id(), equalTo(merged.id()));
        }
    }

    /**
     * The shard's shared W starts empty when the shard opens again, as after a restart; a merge then reuses the W its inputs
     * share, which becomes the shared W, and the flushes that follow use it.
     */
    public void testReopenedShardSharesTheProjectionItsMergeReuses() throws IOException {
        float[] planted = plantedSubspace(MERGE_DIMS);
        try (Directory raw = newDirectory()) {
            AshProjectionMatrix shared;
            try (IndexWriter w = shardWriter(raw)) {
                writeSegments(
                    w,
                    MERGE_DIMS,
                    planted,
                    new int[] { randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE), randomIntBetween(MIN_LEARNED, 2 * FULL_SAMPLE) }
                );
                List<AshProjectionMatrix> segments = projectionMatrices(w);
                shared = segments.get(0);
                assertThat(segments.get(1).id(), equalTo(shared.id()));
            }
            try (IndexWriter w = shardWriter(raw)) {
                w.forceMerge(1);
                assertThat(projectionMatrices(w).get(0).id(), equalTo(shared.id()));
                writeSegments(w, MERGE_DIMS, planted, new int[] { randomIntBetween(MIN_LEARNED, 2 * FULL_SAMPLE) });
                assertThat(projectionMatrices(w).get(1).id(), equalTo(shared.id()));
            }
        }
    }

    /** A shard's directory over {@code raw}, wrapped as {@code Store} wraps it, which closing leaves open, to reopen it. */
    private static Directory shardDirectory(Directory raw) {
        return ShardCodecStateDirectory.wrap(new FilterDirectory(raw) {
            @Override
            public void close() {}
        });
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
     * A random low-rank subspace for {@link #writeSegments}: segments drawn from one subspace share a distribution, so that a
     * W learned from one fits the others; on isotropic vectors no W fits much better than another.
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
        var expected = IvfSegmentConfig.AshConfig.forDims(dims, null);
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
                        assertThat(centroidData.clusterSizes(), equalTo(new int[] { leafReader.maxDoc() }));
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
                    assertThat(centroidData.clusterSizes(), equalTo(new int[] { slices }));
                }
            }
        }
    }

    /**
     * A merged segment that is clustered per slice keeps its doc ids, even when the clustering ends up with a single
     * centroid. Only segments without per-slice structure skip them, and the reader relies on exactly that split. A
     * disabled flat threshold forces the per-slice clustering, and a slice smaller than a cluster gives one centroid.
     */
    public void testSlicedMergeWithSingleCentroidKeepsDocIds() throws IOException {
        String sliceField = "_slice";
        String vectorField = "vector";
        String slice = "s";
        int dimensions = random().nextInt(12, 128);
        int numDocs = random().nextInt(2, MIN_VECTORS_PER_CLUSTER);
        ESNextDiskASHVectorsFormat localFormat = new ESNextDiskASHVectorsFormat(
            AshConfigResolver.fixed(IvfSegmentConfig.AshConfig.defaults()),
            MIN_VECTORS_PER_CLUSTER,
            ESNextDiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
            DenseVectorFieldMapper.ElementType.FLOAT,
            false,
            null,
            1,
            null,
            0,
            sliceField,
            IvfFlushConfigSource.empty(),
            IvfMergeConfigResolver.useCodecDefault(),
            false,
            NoopCircuitBreaker.INSTANCE
        );
        IndexWriterConfig iwc = segmentPerCommitConfig(localFormat);
        iwc.setIndexSort(new Sort(new SortField(sliceField, SortField.Type.STRING, false, SortField.STRING_LAST)));
        try (Directory dir = newDirectory(); IndexWriter w = new IndexWriter(dir, iwc)) {
            for (int i = 0; i < numDocs; i++) {
                Document doc = new Document();
                doc.add(SortedDocValuesField.indexedField(sliceField, new BytesRef(slice)));
                doc.add(new StoredField("id", i));
                doc.add(new KnnFloatVectorField(vectorField, randomUnitRangeVector(dimensions), VectorSimilarityFunction.EUCLIDEAN));
                w.addDocument(doc);
                if (i == numDocs / 2 - 1) {
                    // two segments, so that forceMerge runs the sliced merge
                    w.commit();
                }
            }
            w.commit();
            w.forceMerge(1);
            try (IndexReader reader = DirectoryReader.open(w)) {
                assertEquals(1, reader.leaves().size());
                LeafReader leafReader = reader.leaves().get(0).reader();
                ESNextDiskASHVectorsReader ashReader = ashReader(leafReader, vectorField);
                assertThat(ashReader.getNumSlicesForTest(leafReader.getFieldInfos().fieldInfo(vectorField)), equalTo(1));
                try (IVFVectorsReader.CentroidData<?> centroidData = ashReader.readCentroidData(vectorField)) {
                    assertThat(centroidData.numCentroids(), equalTo(1));
                }

                int ord = leafReader.getSortedDocValues(sliceField).lookupTerm(new BytesRef(slice));
                assertThat(ord, equalTo(0));
                ESAcceptDocs acceptDocs = new ESAcceptDocs.ESAcceptDocsAll(ord, () -> new SliceAcceptDocs(0, leafReader.maxDoc()));
                KnnCollector collector = new TopKnnCollector(2 * numDocs, Integer.MAX_VALUE);
                leafReader.searchNearestVectors(vectorField, randomUnitRangeVector(dimensions), collector, acceptDocs);
                Set<Integer> ids = new HashSet<>();
                for (ScoreDoc scoreDoc : collector.topDocs().scoreDocs) {
                    assertThat(scoreDoc.doc, lessThan(leafReader.maxDoc()));
                    ids.add(leafReader.storedFields().document(scoreDoc.doc).getField("id").numericValue().intValue());
                }
                assertThat(ids, hasSize(numDocs));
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
        return ashFormat(AshConfigResolver.dimsDerived(bits));
    }

    /** An ASH format resolving each field's configuration with {@code resolver}, otherwise with the test defaults. */
    private static ESNextDiskASHVectorsFormat ashFormat(AshConfigResolver resolver) {
        return ashFormat(resolver, MIN_VECTORS_PER_CLUSTER, ESNextDiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER, -1, null);
    }

    private static ESNextDiskASHVectorsFormat ashFormat(
        AshConfigResolver resolver,
        int vectorPerCluster,
        int centroidsPerParentCluster,
        int flatThreshold,
        String sliceField
    ) {
        return new ESNextDiskASHVectorsFormat(
            resolver,
            vectorPerCluster,
            centroidsPerParentCluster,
            DenseVectorFieldMapper.ElementType.FLOAT,
            false,
            null,
            1,
            null,
            flatThreshold,
            sliceField,
            IvfFlushConfigSource.empty(),
            IvfMergeConfigResolver.useCodecDefault(),
            false,
            NoopCircuitBreaker.INSTANCE
        );
    }

    private static ESNextDiskASHVectorsFormat ashSlicedFormat(String sliceField) {
        return ashFormat(
            AshConfigResolver.fixed(randomBitsConfig()),
            MIN_VECTORS_PER_CLUSTER,
            ESNextDiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
            ESNextDiskASHVectorsFormat.defaultFlatThreshold(MIN_VECTORS_PER_CLUSTER),
            sliceField
        );
    }
}
