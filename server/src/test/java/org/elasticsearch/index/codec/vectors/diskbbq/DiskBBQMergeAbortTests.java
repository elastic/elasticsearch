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
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.OneMergeWrappingMergePolicy;
import org.apache.lucene.index.SerialMergeScheduler;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.index.codec.vectors.diskbbq.es94.ES940DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es95.ES950DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.apache.lucene.tests.index.BaseKnnVectorsFormatTestCase.randomVector;
import static org.apache.lucene.tests.index.BaseKnnVectorsFormatTestCase.randomVector8;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * Verifies that a running DiskBBQ merge reacts to {@code OneMerge#isAborted()} the way an IndexWriter close or a
 * stateless primary relocation needs it to: every phase of the IVF merge polls for an abort, an abort raised at any of
 * those polls stops the merge without leaving temp files, partial segments or a broken index behind, and the index can
 * be merged again afterwards.
 * <p>
 * Merges are wrapped the same way {@code IndexEngine} wraps them in stateless, with an {@code isAborted()} override,
 * so the polls counted here are exactly the ones through which a relocation-triggered abort takes effect.
 * <p>
 * Byte fields are merged natively by the ESNext format only. Their centroids are clustered for the second level from
 * an on-heap copy that does not poll, so the byte scenario does not expect, or abort at, a second-level poll.
 */
public class DiskBBQMergeAbortTests extends ESTestCase {

    static {
        LogConfigurator.configureESLogging(); // native access requires logging to be initialized
    }

    private static final String VECTOR_FIELD = "vector";
    private static final String ID_FIELD = "id";
    private static final String VECTORS_PACKAGE = "org.elasticsearch.index.codec.vectors";
    private static final Set<String> IVF_TEMP_FILE_MARKERS = Set.of("ivfvec_", "ivfdoc_", "civf_", "qvec_");
    private static final String SECOND_LEVEL_METHOD = "createCentroidSupplier";
    private static final String SECOND_LEVEL_PHASE = "KMeansFloatVectorValues:" + SECOND_LEVEL_METHOD;

    private static final int VECTORS_PER_CLUSTER = 64;
    // small enough that the merged segment has more centroids than this squared, so the centroids are clustered again
    private static final int CENTROIDS_PER_PARENT_CLUSTER = 4;
    private static final int NUM_SEGMENTS = 4;
    // enough live vectors after the deletes below to run auto calibration on the merged segment
    private static final int NUM_DOCS = IvfAutoCalibration.MIN_VECTORS_FOR_CALIBRATION + 2_000;
    private static final int DELETE_EVERY = 10;

    private ExecutorService mergeExecutorService;
    private int numMergeWorkers = 1;

    @After
    public void shutdownMergeExecutor() {
        if (mergeExecutorService != null) {
            terminate(mergeExecutorService);
        }
    }

    public void testES920MergeAbort() throws IOException {
        runAbortScenario(
            () -> new ES920DiskBBQVectorsFormat(
                VECTORS_PER_CLUSTER,
                CENTROIDS_PER_PARENT_CLUSTER,
                DenseVectorFieldMapper.ElementType.FLOAT,
                false,
                mergeExecutorService,
                numMergeWorkers
            ),
            VectorEncoding.FLOAT32,
            "ES920DiskBBQVectorsWriter",
            false
        );
    }

    public void testES940MergeAbort() throws IOException {
        ES940DiskBBQVectorsFormat.QuantEncoding encoding = randomFrom(
            ES940DiskBBQVectorsFormat.QuantEncoding.ONE_BIT_4BIT_QUERY,
            ES940DiskBBQVectorsFormat.QuantEncoding.TWO_BIT_4BIT_QUERY_PACKED,
            ES940DiskBBQVectorsFormat.QuantEncoding.FOUR_BIT_SYMMETRIC_PACKED,
            ES940DiskBBQVectorsFormat.QuantEncoding.SEVEN_BIT_SYMMETRIC
        );
        boolean precondition = randomBoolean();
        runAbortScenario(
            () -> new ES940DiskBBQVectorsFormat(
                encoding,
                VECTORS_PER_CLUSTER,
                CENTROIDS_PER_PARENT_CLUSTER,
                DenseVectorFieldMapper.ElementType.FLOAT,
                false,
                mergeExecutorService,
                numMergeWorkers,
                precondition,
                ES940DiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION
            ),
            VectorEncoding.FLOAT32,
            "ES940DiskBBQVectorsWriter",
            false
        );
    }

    public void testES950MergeAbort() throws IOException {
        QuantEncoding encoding = randomFrom(QuantEncoding.values());
        boolean precondition = randomBoolean();
        runAbortScenario(
            () -> new ES950DiskBBQVectorsFormat(
                encoding,
                VECTORS_PER_CLUSTER,
                CENTROIDS_PER_PARENT_CLUSTER,
                DenseVectorFieldMapper.ElementType.FLOAT,
                false,
                mergeExecutorService,
                numMergeWorkers,
                precondition,
                ES950DiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                0,
                IvfFlushConfigSource.empty(),
                IvfAutoCalibration.mergeConfigResolver(VECTORS_PER_CLUSTER, IvfAutoCalibrationProfile.QUALITY),
                false
            ),
            VectorEncoding.FLOAT32,
            "ES950DiskBBQVectorsWriter",
            true
        );
    }

    public void testESNextMergeAbort() throws IOException {
        QuantEncoding encoding = randomFrom(QuantEncoding.values());
        boolean precondition = randomBoolean();
        runAbortScenario(
            () -> new ESNextDiskBBQVectorsFormat(
                encoding,
                VECTORS_PER_CLUSTER,
                CENTROIDS_PER_PARENT_CLUSTER,
                DenseVectorFieldMapper.ElementType.FLOAT,
                false,
                mergeExecutorService,
                numMergeWorkers,
                precondition,
                ESNextDiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                0,
                null,
                IvfFlushConfigSource.empty(),
                IvfAutoCalibration.mergeConfigResolver(VECTORS_PER_CLUSTER, IvfAutoCalibrationProfile.QUALITY),
                false
            ),
            VectorEncoding.FLOAT32,
            "ESNextDiskBBQVectorsWriter",
            true
        );
    }

    public void testESNextByteMergeAbort() throws IOException {
        runAbortScenario(
            () -> new ESNextDiskBBQVectorsFormat(
                QuantEncoding.ONE_BIT_4BIT_QUERY,
                VECTORS_PER_CLUSTER,
                CENTROIDS_PER_PARENT_CLUSTER,
                DenseVectorFieldMapper.ElementType.BYTE,
                false,
                mergeExecutorService,
                numMergeWorkers,
                false,
                ESNextDiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                0,
                null,
                IvfFlushConfigSource.empty(),
                IvfAutoCalibration.mergeConfigResolver(VECTORS_PER_CLUSTER, IvfAutoCalibrationProfile.QUALITY),
                false
            ),
            VectorEncoding.BYTE,
            "ESNextDiskBBQVectorsWriter",
            true
        );
    }

    public void testESNextASHMergeAbort() throws IOException {
        runAbortScenario(
            () -> new ESNextDiskASHVectorsFormat(
                AshConfigResolver.fixed(IvfSegmentConfig.AshConfig.defaults()),
                VECTORS_PER_CLUSTER,
                CENTROIDS_PER_PARENT_CLUSTER,
                DenseVectorFieldMapper.ElementType.FLOAT,
                false,
                mergeExecutorService,
                numMergeWorkers,
                null,
                0,
                null,
                IvfFlushConfigSource.empty(),
                IvfMergeConfigResolver.useCodecDefault(),
                false
            ),
            VectorEncoding.FLOAT32,
            null, // ASH reads every vector it encodes through the off-heap values, which poll on their own
            false
        );
    }

    /**
     * Runs the same forced merge three times over identical indices. The first run is not aborted and records which
     * code polled for an abort. The second run aborts the merge at one of the polls made from the IVF code, picked at
     * random. The third run aborts while the centroids are clustered for the second level, which reads through the same
     * off-heap values as the first level and would otherwise not be told apart from it. Both aborted runs check that
     * the abort landed in the IVF code, in the same phase as in the first run when the merge is single threaded, and
     * that the index is left in a clean state.
     *
     * @param format             builds the vectors format under test; it may use the merge executor of this test and
     *                           must build an equivalent format on every call so all runs poll in the same order
     * @param encoding           the encoding of the indexed vectors, which decides the off-heap values class the
     *                           clustering reads through and whether a second-level poll is expected
     * @param postingsWriterClass the class that writes the posting lists from the quantized temp file and is expected to
     *                           poll for an abort once per centroid, or {@code null} when the format has no such pass
     * @param expectCalibration  whether auto calibration runs on merge for this format and is expected to poll
     */
    private void runAbortScenario(
        Supplier<KnnVectorsFormat> format,
        VectorEncoding encoding,
        String postingsWriterClass,
        boolean expectCalibration
    ) throws IOException {
        if (randomBoolean()) {
            numMergeWorkers = randomIntBetween(2, 4);
            mergeExecutorService = Executors.newFixedThreadPool(numMergeWorkers);
        }
        int dims = randomIntBetween(16, 32);
        TestVectors vectors = switch (encoding) {
            case FLOAT32 -> FloatVectors.random(NUM_DOCS, dims);
            case BYTE -> ByteVectors.random(NUM_DOCS, dims);
        };
        boolean expectSecondLevel = encoding == VectorEncoding.FLOAT32;
        int liveDocs = NUM_DOCS - NUM_DOCS / DELETE_EVERY;

        // dry run: the merge completes, and we learn which polls come from the IVF code
        List<String> phases = new ArrayList<>();
        AbortingMergePolicy dryRun = new AbortingMergePolicy(Long.MAX_VALUE, phases);
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = newIndexWriter(dir, format.get(), vectors)) {
                writer.getConfig().setMergePolicy(dryRun);
                writer.forceMerge(1);
                assertMergedAndSearchable(writer, liveDocs, vectors);
            }
        }
        List<Long> ivfPolls = new ArrayList<>();
        List<Long> secondLevelPolls = new ArrayList<>();
        for (int i = 0; i < phases.size(); i++) {
            if (phases.get(i) != null) {
                ivfPolls.add(i + 1L);
            }
            if (SECOND_LEVEL_PHASE.equals(phases.get(i))) {
                secondLevelPolls.add(i + 1L);
            }
        }
        assertThat("the IVF merge code never polled for an abort", ivfPolls, not(empty()));
        // the raw-vector dump and the hand-over to the flat vectors delegate poll from the base writer, clustering and
        // quantization poll through the off-heap values they read the vectors from, the postings pass polls per centroid
        List<String> expectedPhases = new ArrayList<>(List.of("IVFVectorsWriter", vectors.valuesClass()));
        if (expectSecondLevel) {
            assertThat("the second-level clustering never polled for an abort", secondLevelPolls, not(empty()));
            expectedPhases.add(SECOND_LEVEL_PHASE);
        }
        if (postingsWriterClass != null) {
            expectedPhases.add(postingsWriterClass);
        }
        if (expectCalibration) {
            expectedPhases.add("IvfAutoCalibration");
        }
        assertThat(phases, hasItems(expectedPhases.toArray(String[]::new)));

        abortAndVerify(format, vectors, liveDocs, phases, randomFrom(ivfPolls));
        if (expectSecondLevel) {
            abortAndVerify(format, vectors, liveDocs, phases, randomFrom(secondLevelPolls));
        }
    }

    /**
     * Aborts the merge at the {@code abortAt}th poll, which must be one of the IVF polls recorded in
     * {@code dryRunPhases}, and checks the merge leaves the index untouched and mergeable.
     */
    private void abortAndVerify(
        Supplier<KnnVectorsFormat> format,
        TestVectors vectors,
        int liveDocs,
        List<String> dryRunPhases,
        long abortAt
    ) throws IOException {
        List<String> abortPhases = new ArrayList<>();
        AbortingMergePolicy aborting = new AbortingMergePolicy(abortAt, abortPhases);
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = newIndexWriter(dir, format.get(), vectors)) {
                writer.getConfig().setMergePolicy(aborting);
                IOException e = expectThrows(IOException.class, () -> writer.forceMerge(1));
                assertThat(e.getCause(), instanceOf(MergePolicy.MergeAbortedException.class));
                assertThat(aborting.polls.get(), greaterThanOrEqualTo(abortAt));
                String abortedPhase = abortPhases.get((int) abortAt - 1);
                assertNotNull("the abort did not land in the IVF merge code", abortedPhase);
                if (mergeExecutorService == null) {
                    assertEquals(dryRunPhases.get((int) abortAt - 1), abortedPhase);
                }
                try (DirectoryReader reader = DirectoryReader.open(writer)) {
                    assertEquals("the aborted merge must not have produced a segment", NUM_SEGMENTS, reader.leaves().size());
                }
                // the writer deletes its own temp files as soon as the merge is abandoned
                for (String file : dir.listAll()) {
                    for (String marker : IVF_TEMP_FILE_MARKERS) {
                        assertFalse("temp file left behind by the aborted merge: " + file, file.contains(marker));
                    }
                }
                // no natural merge should run while closing
                writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);
            }
            // closing the writer rolls back the partial merged segment
            for (String file : dir.listAll()) {
                assertFalse("temp file left behind after close: " + file, file.endsWith(".tmp"));
            }
            TestUtil.checkIndex(dir);

            // the index merges fine once the abort is lifted
            IndexWriterConfig config = newIndexWriterConfig();
            config.setCodec(TestUtil.alwaysKnnVectorsFormat(format.get()));
            config.setMergeScheduler(new SerialMergeScheduler());
            config.setMergePolicy(new AbortingMergePolicy(Long.MAX_VALUE, new ArrayList<>()));
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                writer.forceMerge(1);
                assertMergedAndSearchable(writer, liveDocs, vectors);
            }
        }
    }

    /**
     * Indexes {@code vectors} into {@link #NUM_SEGMENTS} segments and deletes every {@link #DELETE_EVERY}th document,
     * so the merge has to deal with deleted vectors.
     */
    private static IndexWriter newIndexWriter(Directory dir, KnnVectorsFormat format, TestVectors vectors) throws IOException {
        IndexWriterConfig config = newIndexWriterConfig();
        config.setCodec(TestUtil.alwaysKnnVectorsFormat(format));
        config.setMergePolicy(NoMergePolicy.INSTANCE);
        // merges run on the thread calling forceMerge, so the polls are deterministic between the two runs
        config.setMergeScheduler(new SerialMergeScheduler());
        // only the explicit flushes below create segments
        config.setMaxBufferedDocs(vectors.size() + 1);
        config.setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        IndexWriter writer = new IndexWriter(dir, config);
        int docsPerSegment = vectors.size() / NUM_SEGMENTS;
        for (int i = 0; i < vectors.size(); i++) {
            Document document = new Document();
            document.add(new StringField(ID_FIELD, Integer.toString(i), Field.Store.NO));
            document.add(vectors.field(i));
            writer.addDocument(document);
            if ((i + 1) % docsPerSegment == 0) {
                writer.flush();
            }
        }
        for (int i = 0; i < vectors.size(); i += DELETE_EVERY) {
            writer.deleteDocuments(new Term(ID_FIELD, Integer.toString(i)));
        }
        writer.commit();
        try (DirectoryReader reader = DirectoryReader.open(writer)) {
            assertEquals(NUM_SEGMENTS, reader.leaves().size());
        }
        return writer;
    }

    private static void assertMergedAndSearchable(IndexWriter writer, int liveDocs, TestVectors vectors) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(writer)) {
            assertEquals(1, reader.leaves().size());
            vectors.assertSearchable(reader.leaves().get(0).reader(), liveDocs);
        }
    }

    /**
     * The vectors of one scenario in the encoding under test: how they are indexed, which off-heap values class the
     * clustering reads them through at merge time, and how the merged segment is searched.
     */
    private interface TestVectors {
        int size();

        IndexableField field(int ord);

        String valuesClass();

        void assertSearchable(LeafReader reader, int liveDocs) throws IOException;
    }

    private record FloatVectors(float[][] vectors) implements TestVectors {
        static FloatVectors random(int numDocs, int dims) {
            float[][] vectors = new float[numDocs][];
            for (int i = 0; i < numDocs; i++) {
                vectors[i] = randomVector(dims);
            }
            return new FloatVectors(vectors);
        }

        @Override
        public int size() {
            return vectors.length;
        }

        @Override
        public IndexableField field(int ord) {
            return new KnnFloatVectorField(VECTOR_FIELD, vectors[ord], VectorSimilarityFunction.EUCLIDEAN);
        }

        @Override
        public String valuesClass() {
            return "KMeansFloatVectorValues";
        }

        @Override
        public void assertSearchable(LeafReader reader, int liveDocs) throws IOException {
            assertEquals(liveDocs, reader.getFloatVectorValues(VECTOR_FIELD).size());
            TopDocs topDocs = reader.searchNearestVectors(
                VECTOR_FIELD,
                vectors[0],
                10,
                AcceptDocs.fromLiveDocs(reader.getLiveDocs(), reader.maxDoc()),
                Integer.MAX_VALUE
            );
            assertThat(topDocs.scoreDocs.length, greaterThan(0));
        }
    }

    private record ByteVectors(byte[][] vectors) implements TestVectors {
        static ByteVectors random(int numDocs, int dims) {
            byte[][] vectors = new byte[numDocs][];
            for (int i = 0; i < numDocs; i++) {
                vectors[i] = randomVector8(dims);
            }
            return new ByteVectors(vectors);
        }

        @Override
        public int size() {
            return vectors.length;
        }

        @Override
        public IndexableField field(int ord) {
            return new KnnByteVectorField(VECTOR_FIELD, vectors[ord], VectorSimilarityFunction.EUCLIDEAN);
        }

        @Override
        public String valuesClass() {
            return "KMeansByteVectorValues";
        }

        @Override
        public void assertSearchable(LeafReader reader, int liveDocs) throws IOException {
            assertEquals(liveDocs, reader.getByteVectorValues(VECTOR_FIELD).size());
            TopDocs topDocs = reader.searchNearestVectors(
                VECTOR_FIELD,
                vectors[0],
                10,
                AcceptDocs.fromLiveDocs(reader.getLiveDocs(), reader.maxDoc()),
                Integer.MAX_VALUE
            );
            assertThat(topDocs.scoreDocs.length, greaterThan(0));
        }
    }

    /**
     * Wraps every merge so that {@code isAborted()} counts how often it is polled and marks the merge as aborted on the
     * {@code abortAt}th poll, the same way the stateless {@code IndexEngine} marks a merge as aborted from its
     * {@code isAborted()} override once a relocation starts. The phase of each poll, see {@link #pollPhase()}, is
     * recorded in {@code phases} at the index of the poll.
     */
    private static class AbortingMergePolicy extends OneMergeWrappingMergePolicy {

        final AtomicLong polls;

        AbortingMergePolicy(long abortAt, List<String> phases) {
            this(new AtomicLong(), abortAt, phases);
        }

        private AbortingMergePolicy(AtomicLong polls, long abortAt, List<String> phases) {
            super(new TieredMergePolicy(), toWrap -> wrap(toWrap, polls, abortAt, phases));
            this.polls = polls;
        }

        private static MergePolicy.OneMerge wrap(MergePolicy.OneMerge toWrap, AtomicLong polls, long abortAt, List<String> phases) {
            return new MergePolicy.OneMerge(toWrap) {
                @Override
                public boolean isAborted() {
                    if (super.isAborted()) {
                        return true;
                    }
                    long poll;
                    synchronized (phases) {
                        poll = polls.incrementAndGet();
                        phases.add(pollPhase());
                    }
                    if (poll == abortAt) {
                        setAborted();
                    }
                    return super.isAborted();
                }
            };
        }
    }

    /**
     * The phase of the current poll: the simple name of the outermost class of the innermost frame from this package
     * on the stack, skipping this test and the small helper that only forwards to the abort check, or {@code null} for
     * a poll made by Lucene itself. Polls made while the centroids are clustered for the second level carry the
     * {@link #SECOND_LEVEL_METHOD} suffix, since they read through the same class as the first-level clustering.
     */
    private static String pollPhase() {
        List<StackWalker.StackFrame> frames = StackWalker.getInstance()
            .walk(
                stack -> stack.filter(frame -> frame.getClassName().startsWith(VECTORS_PACKAGE))
                    .filter(frame -> frame.getClassName().startsWith(DiskBBQMergeAbortTests.class.getName()) == false)
                    .filter(frame -> frame.getMethodName().equals("checkAbort") == false)
                    .toList()
            );
        if (frames.isEmpty()) {
            return null;
        }
        String phase = outerSimpleName(frames.get(0).getClassName());
        if (frames.stream().anyMatch(frame -> frame.getMethodName().equals(SECOND_LEVEL_METHOD))) {
            return phase + ":" + SECOND_LEVEL_METHOD;
        }
        return phase;
    }

    private static String outerSimpleName(String className) {
        String simpleName = className.substring(className.lastIndexOf('.') + 1);
        int inner = simpleName.indexOf('$');
        return inner < 0 ? simpleName : simpleName.substring(0, inner);
    }
}
