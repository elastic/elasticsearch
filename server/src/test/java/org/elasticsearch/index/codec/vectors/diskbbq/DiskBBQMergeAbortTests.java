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
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.OneMergeWrappingMergePolicy;
import org.apache.lucene.index.SerialMergeScheduler;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat.MAX_PRECONDITIONING_BLOCK_DIMS;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat.MIN_CENTROIDS_PER_PARENT_CLUSTER;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat.MIN_PRECONDITIONING_BLOCK_DIMS;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat.MIN_VECTORS_PER_CLUSTER;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * Verifies that a running DiskBBQ merge reacts to {@code OneMerge#isAborted()} the way an IndexWriter close or a
 * stateless primary relocation needs it to: an abort raised at any of the polls made from the IVF merge code stops the
 * merge without leaving temp files, partial segments or a broken index behind, and the index can be merged again
 * afterward.
 * <p>
 * The format under test is ESNext DiskBBQ with float or byte vectors, or ESNext ASH with float vectors, with the
 * parameters randomized the same way the format tests do it.
 */
public class DiskBBQMergeAbortTests extends ESTestCase {

    static {
        LogConfigurator.configureESLogging(); // native access requires logging to be initialized
    }

    private static final String VECTOR_FIELD = "vector";
    private static final String VECTORS_PACKAGE = "org.elasticsearch.index.codec.vectors";
    private static final Set<String> IVF_TEMP_FILE_MARKERS = Set.of("ivfvec_", "ivfdoc_", "civf_", "qvec_");

    private static final int NUM_SEGMENTS = 4;
    private static final int NUM_DOCS = 3_000;

    /**
     * Runs the same forced merge twice over identical indices. The first run completes and records which polls were
     * made from the IVF code. The second run aborts the merge at one of those polls, picked at random, and checks the
     * index is left in a clean state.
     */
    public void testMergeAbort() throws IOException {
        VectorEncoding encoding = randomFrom(VectorEncoding.values());
        int dims = randomIntBetween(16, 32);
        KnnVectorsFormat format = randomFormat(encoding);
        logger.info("merge abort test with {} vectors of {} dims and format {}", encoding, dims, format);
        TestVectors vectors = TestVectors.random(encoding, NUM_DOCS, dims);

        AbortingMergePolicy dryRun = new AbortingMergePolicy(Long.MAX_VALUE);
        try (Directory dir = newDirectory(); IndexWriter writer = newIndexWriter(dir, format, vectors)) {
            writer.getConfig().setMergePolicy(dryRun);
            writer.forceMerge(1);
            assertMergedAndSearchable(writer, vectors);
        }
        assertThat("the IVF merge code never polled for an abort", dryRun.ivfPolls, not(empty()));

        AbortingMergePolicy aborting = new AbortingMergePolicy(randomFrom(dryRun.ivfPolls));
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = newIndexWriter(dir, format, vectors)) {
                writer.getConfig().setMergePolicy(aborting);
                IOException e = expectThrows(IOException.class, () -> writer.forceMerge(1));
                assertThat(e.getCause(), instanceOf(MergePolicy.MergeAbortedException.class));
                assertTrue("the abort did not land in the IVF merge code", aborting.abortedFromIvfCode.get());
                try (DirectoryReader reader = DirectoryReader.open(writer)) {
                    assertEquals("the aborted merge must not have produced a segment", NUM_SEGMENTS, reader.leaves().size());
                }
                // the writer deletes its own temp files as soon as the merge is abandoned
                assertNoFile(
                    dir,
                    "temp file left behind by the aborted merge",
                    file -> IVF_TEMP_FILE_MARKERS.stream().anyMatch(file::contains)
                );
                // no natural merge should run while closing
                writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);
            }
            // closing the writer rolls back the partial merged segment
            assertNoFile(dir, "temp file left behind after close", file -> file.endsWith(".tmp"));
            TestUtil.checkIndex(dir);

            // the index merges fine once the abort is lifted
            try (IndexWriter writer = new IndexWriter(dir, indexWriterConfig(format))) {
                writer.forceMerge(1);
                assertMergedAndSearchable(writer, vectors);
            }
        }
    }

    private static void assertNoFile(Directory dir, String message, Predicate<String> unexpected) throws IOException {
        for (String file : dir.listAll()) {
            assertFalse(message + ": " + file, unexpected.test(file));
        }
    }

    /**
     * Builds the format with the small cluster sizes the format tests use, so the merged segment has several clusters
     * and usually a second level. ASH only merges float vectors natively, so byte vectors always get the DiskBBQ format.
     */
    private static KnnVectorsFormat randomFormat(VectorEncoding encoding) {
        int vectorsPerCluster = randomIntBetween(MIN_VECTORS_PER_CLUSTER, 2 * MIN_VECTORS_PER_CLUSTER);
        int centroidsPerParentCluster = randomIntBetween(MIN_CENTROIDS_PER_PARENT_CLUSTER, 7);
        if (encoding == VectorEncoding.FLOAT32 && randomBoolean()) {
            return new ESNextDiskASHVectorsFormat(vectorsPerCluster, centroidsPerParentCluster, null);
        }
        boolean precondition = randomBoolean();
        int preconditioningBlockDimension = precondition
            ? randomIntBetween(MIN_PRECONDITIONING_BLOCK_DIMS, MAX_PRECONDITIONING_BLOCK_DIMS - 1)
            : DEFAULT_PRECONDITIONING_BLOCK_DIMENSION;
        return new ESNextDiskBBQVectorsFormat(
            randomFrom(QuantEncoding.values()),
            vectorsPerCluster,
            centroidsPerParentCluster,
            encoding == VectorEncoding.BYTE ? DenseVectorFieldMapper.ElementType.BYTE : DenseVectorFieldMapper.ElementType.FLOAT,
            false,
            null,
            1,
            precondition,
            preconditioningBlockDimension,
            null
        );
    }

    /**
     * Indexes {@code vectors} into {@link #NUM_SEGMENTS} segments.
     */
    private static IndexWriter newIndexWriter(Directory dir, KnnVectorsFormat format, TestVectors vectors) throws IOException {
        IndexWriterConfig config = indexWriterConfig(format);
        config.setMergePolicy(NoMergePolicy.INSTANCE);
        // only the explicit flushes below create segments
        config.setMaxBufferedDocs(vectors.size() + 1);
        config.setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        IndexWriter writer = new IndexWriter(dir, config);
        int docsPerSegment = vectors.size() / NUM_SEGMENTS;
        for (int i = 0; i < vectors.size(); i++) {
            Document document = new Document();
            document.add(vectors.field(i));
            writer.addDocument(document);
            if ((i + 1) % docsPerSegment == 0) {
                writer.flush();
            }
        }
        writer.commit();
        try (DirectoryReader reader = DirectoryReader.open(writer)) {
            assertEquals(NUM_SEGMENTS, reader.leaves().size());
        }
        return writer;
    }

    private static IndexWriterConfig indexWriterConfig(KnnVectorsFormat format) {
        IndexWriterConfig config = newIndexWriterConfig();
        config.setCodec(TestUtil.alwaysKnnVectorsFormat(format));
        // merges run on the thread calling forceMerge, so the polls are deterministic between the two runs
        config.setMergeScheduler(new SerialMergeScheduler());
        return config;
    }

    private static void assertMergedAndSearchable(IndexWriter writer, TestVectors vectors) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(writer)) {
            assertEquals(1, reader.leaves().size());
            vectors.assertSearchable(reader.leaves().get(0).reader());
        }
    }

    /**
     * The vectors of one run in the encoding under test. The encoding is decided once, in {@link #random}; everything
     * else reads the vectors through this interface.
     */
    private sealed interface TestVectors permits FloatVectors, ByteVectors {

        int size();

        IndexableField field(int ord);

        /** The segment holds every vector and a search for the first one returns hits. */
        void assertSearchable(LeafReader leaf) throws IOException;

        static TestVectors random(VectorEncoding encoding, int numDocs, int dims) {
            return switch (encoding) {
                case FLOAT32 -> {
                    float[][] vectors = new float[numDocs][];
                    for (int i = 0; i < numDocs; i++) {
                        vectors[i] = VectorTestUtils.randomFloatVector(dims);
                    }
                    yield new FloatVectors(vectors);
                }
                case BYTE -> {
                    byte[][] vectors = new byte[numDocs][];
                    for (int i = 0; i < numDocs; i++) {
                        vectors[i] = VectorTestUtils.randomByteVector(dims);
                    }
                    yield new ByteVectors(vectors);
                }
            };
        }
    }

    private record FloatVectors(float[][] vectors) implements TestVectors {
        @Override
        public int size() {
            return vectors.length;
        }

        @Override
        public IndexableField field(int ord) {
            return new KnnFloatVectorField(VECTOR_FIELD, vectors[ord], VectorSimilarityFunction.EUCLIDEAN);
        }

        @Override
        public void assertSearchable(LeafReader leaf) throws IOException {
            assertEquals(size(), leaf.getFloatVectorValues(VECTOR_FIELD).size());
            TopDocs topDocs = leaf.searchNearestVectors(VECTOR_FIELD, vectors[0], 10, acceptAll(leaf), Integer.MAX_VALUE);
            assertThat(topDocs.scoreDocs.length, greaterThan(0));
        }
    }

    private record ByteVectors(byte[][] vectors) implements TestVectors {
        @Override
        public int size() {
            return vectors.length;
        }

        @Override
        public IndexableField field(int ord) {
            return new KnnByteVectorField(VECTOR_FIELD, vectors[ord], VectorSimilarityFunction.EUCLIDEAN);
        }

        @Override
        public void assertSearchable(LeafReader leaf) throws IOException {
            assertEquals(size(), leaf.getByteVectorValues(VECTOR_FIELD).size());
            TopDocs topDocs = leaf.searchNearestVectors(VECTOR_FIELD, vectors[0], 10, acceptAll(leaf), Integer.MAX_VALUE);
            assertThat(topDocs.scoreDocs.length, greaterThan(0));
        }
    }

    private static AcceptDocs acceptAll(LeafReader leaf) {
        return AcceptDocs.fromLiveDocs(leaf.getLiveDocs(), leaf.maxDoc());
    }

    /**
     * Wraps every merge so that {@code isAborted()} counts how often it is polled and marks the merge as aborted on the
     * {@code abortAt}th poll, the same way the stateless {@code IndexEngine} marks a merge as aborted from its
     * {@code isAborted()} override once a relocation starts. The polls made from the IVF merge code, as opposed to
     * Lucene's own, are collected in {@link #ivfPolls}.
     */
    private static class AbortingMergePolicy extends OneMergeWrappingMergePolicy {

        final List<Long> ivfPolls;
        final AtomicBoolean abortedFromIvfCode;

        AbortingMergePolicy(long abortAt) {
            this(abortAt, new AtomicLong(), new CopyOnWriteArrayList<>(), new AtomicBoolean());
        }

        private AbortingMergePolicy(long abortAt, AtomicLong polls, List<Long> ivfPolls, AtomicBoolean abortedFromIvfCode) {
            super(new TieredMergePolicy(), toWrap -> wrap(toWrap, abortAt, polls, ivfPolls, abortedFromIvfCode));
            this.ivfPolls = ivfPolls;
            this.abortedFromIvfCode = abortedFromIvfCode;
        }

        private static MergePolicy.OneMerge wrap(
            MergePolicy.OneMerge toWrap,
            long abortAt,
            AtomicLong polls,
            List<Long> ivfPolls,
            AtomicBoolean abortedFromIvfCode
        ) {
            return new MergePolicy.OneMerge(toWrap) {
                @Override
                public boolean isAborted() {
                    if (super.isAborted()) {
                        return true;
                    }
                    long poll = polls.incrementAndGet();
                    boolean fromIvfCode = polledFromIvfCode();
                    if (fromIvfCode) {
                        ivfPolls.add(poll);
                    }
                    if (poll == abortAt) {
                        abortedFromIvfCode.set(fromIvfCode);
                        setAborted();
                    }
                    return super.isAborted();
                }
            };
        }
    }

    /**
     * Whether the current poll was made from the vectors code rather than from Lucene itself.
     */
    private static boolean polledFromIvfCode() {
        return StackWalker.getInstance()
            .walk(
                stack -> stack.anyMatch(
                    frame -> frame.getClassName().startsWith(VECTORS_PACKAGE)
                        && frame.getClassName().startsWith(DiskBBQMergeAbortTests.class.getName()) == false
                )
            );
    }
}
