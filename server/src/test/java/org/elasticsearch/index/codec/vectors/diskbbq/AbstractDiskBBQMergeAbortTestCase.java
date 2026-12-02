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
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsWriter;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat.MAX_PRECONDITIONING_BLOCK_DIMS;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat.MIN_CENTROIDS_PER_PARENT_CLUSTER;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat.MIN_PRECONDITIONING_BLOCK_DIMS;
import static org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat.MIN_VECTORS_PER_CLUSTER;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Verifies that a running DiskBBQ merge reacts to {@code OneMerge#isAborted()} the way an IndexWriter close or a
 * stateless primary relocation needs it to.
 * <p>
 * Subclasses provide the vector encoding and element type.
 *
 * @param <V> the vector type
 */
public abstract class AbstractDiskBBQMergeAbortTestCase<V> extends ESTestCase {

    protected static final String VECTOR_FIELD = "vector";
    private static final String VECTORS_PACKAGE = "org.elasticsearch.index.codec.vectors";
    private static final Set<String> IVF_TEMP_FILE_MARKERS = Set.of("ivfvec_", "ivfdoc_", "civf_", "qvec_");

    private static final int NUM_SEGMENTS = 4;
    private static final int NUM_DOCS = 3_000;

    /**
     * The element type of the field under test.
     */
    protected abstract DenseVectorFieldMapper.ElementType elementType();

    /**
     * Creates random vectors of {@code dims} dimensions in the encoding under test, one per call.
     */
    protected abstract Supplier<V> randomVectorSupplier(int dims);

    /**
     * The field that indexes {@code vector} under {@link #VECTOR_FIELD}.
     */
    protected abstract IndexableField field(V vector);

    /**
     * The values class the clustering reads the vectors through at merge time.
     */
    protected abstract Class<?> valuesClass();

    /**
     * Asserts that {@code leaf} holds every one of {@code vectors} and that a nearest-vector search for the first of
     * them returns hits.
     */
    protected abstract void assertSearchable(LeafReader leaf, List<V> vectors) throws IOException;

    /**
     * The format to use for the index.
     */
    protected KnnVectorsFormat randomFormat() {
        return randomDiskBBQFormat(elementType());
    }

    /**
     * Aborts the merge at the first poll made by {@link #valuesClass()}, which proves the abort check reaches the
     * reader the clustering uses and the abort comes back out of the clustering.
     */
    public void testAbortDuringClustering() throws IOException {
        abortDuring(randomFormat(), new AbortSite(valuesClass().getSimpleName(), null, 1));
    }

    /**
     * Aborts the merge at the second per-centroid poll of the postings pass, so that one posting list has been written
     * and the quantized vectors temp file exists when the abort hits. This proves the writer polls per centroid rather
     * than once on entry, and that it cleans up the temp file.
     */
    public void testAbortDuringPostingsWrite() throws IOException {
        AbortSite postingsWrite = new AbortSite(ESNextDiskBBQVectorsWriter.class.getSimpleName(), "buildAndWritePostingsLists", 2);
        abortDuring(randomDiskBBQFormat(elementType()), postingsWrite);
    }

    /**
     * Force merges a fresh index with {@code format}, aborting the merge at {@code site}. Then checks the index is left
     * in a clean state and merges fine afterwards.
     */
    private void abortDuring(KnnVectorsFormat format, AbortSite site) throws IOException {
        int dims = randomIntBetween(16, 32);
        logger.info("merge abort at [{}] with {} dims and format {}", site, dims, format);
        Supplier<V> randomVector = randomVectorSupplier(dims);
        List<V> vectors = new ArrayList<>(NUM_DOCS);
        for (int i = 0; i < NUM_DOCS; i++) {
            vectors.add(randomVector.get());
        }

        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = newIndexWriter(dir, format, vectors)) {
                writer.getConfig().setMergePolicy(new AbortingMergePolicy(site));
                IOException e = expectThrows(IOException.class, "no poll from [" + site + "]", () -> writer.forceMerge(1));
                assertThat(e.getCause(), instanceOf(MergePolicy.MergeAbortedException.class));
                // the writer deletes its own temp files as soon as the merge is abandoned
                assertNoFile(
                    dir,
                    "temp file left behind by the aborted merge",
                    file -> IVF_TEMP_FILE_MARKERS.stream().anyMatch(file::contains)
                );
                // no natural merge should run while closing
                writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);
            }
            TestUtil.checkIndex(dir);

            // the index merges fine once the abort is lifted
            try (IndexWriter writer = new IndexWriter(dir, indexWriterConfig(format))) {
                writer.forceMerge(1);
                try (DirectoryReader reader = DirectoryReader.open(writer)) {
                    assertEquals(1, reader.leaves().size());
                    LeafReader leaf = reader.leaves().get(0).reader();
                    assertEquals(vectors.size(), leaf.numDocs());
                    assertSearchable(leaf, vectors);
                }
            }
        }
    }

    private static void assertNoFile(Directory dir, String message, Predicate<String> unexpected) throws IOException {
        for (String file : dir.listAll()) {
            assertFalse(message + ": " + file, unexpected.test(file));
        }
    }

    /** A cluster size in the low band the format tests use, so that the merged segment has several clusters. */
    protected static int randomVectorsPerCluster() {
        return randomIntBetween(MIN_VECTORS_PER_CLUSTER, 2 * MIN_VECTORS_PER_CLUSTER);
    }

    /** A parent cluster size small enough for the centroids to be clustered again for the second level. */
    protected static int randomCentroidsPerParentCluster() {
        return randomIntBetween(MIN_CENTROIDS_PER_PARENT_CLUSTER, 7);
    }

    /**
     * Random DiskBBQ format and parameters.
     */
    protected static KnnVectorsFormat randomDiskBBQFormat(DenseVectorFieldMapper.ElementType elementType) {
        boolean precondition = randomBoolean();
        int preconditioningBlockDimension = precondition
            ? randomIntBetween(MIN_PRECONDITIONING_BLOCK_DIMS, MAX_PRECONDITIONING_BLOCK_DIMS - 1)
            : DEFAULT_PRECONDITIONING_BLOCK_DIMENSION;
        return new ESNextDiskBBQVectorsFormat(
            randomFrom(QuantEncoding.values()),
            randomVectorsPerCluster(),
            randomCentroidsPerParentCluster(),
            elementType,
            false,
            null,
            1,
            precondition,
            preconditioningBlockDimension,
            null
        );
    }

    protected static AcceptDocs acceptAll(LeafReader leaf) {
        return AcceptDocs.fromLiveDocs(leaf.getLiveDocs(), leaf.maxDoc());
    }

    /**
     * Indexes {@code vectors} into {@link #NUM_SEGMENTS} segments.
     */
    private IndexWriter newIndexWriter(Directory dir, KnnVectorsFormat format, List<V> vectors) throws IOException {
        IndexWriterConfig config = indexWriterConfig(format);
        config.setMergePolicy(NoMergePolicy.INSTANCE);
        // only the explicit flushes below create segments
        config.setMaxBufferedDocs(vectors.size() + 1);
        config.setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        IndexWriter writer = new IndexWriter(dir, config);
        int docsPerSegment = vectors.size() / NUM_SEGMENTS;
        for (int i = 0; i < vectors.size(); i++) {
            Document document = new Document();
            document.add(field(vectors.get(i)));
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
        // merges run on the thread calling forceMerge, so the polls are deterministic between the runs
        config.setMergeScheduler(new SerialMergeScheduler());
        return config;
    }

    /**
     * A poll site in the vectors code: the outer class of the innermost vectors frame on the stack and, when set, a
     * method that must be on the stack above it. {@code abortOnMatch} is the matching poll to abort at, counted from
     * one, for sites whose first poll comes before the work the abort is meant to interrupt.
     */
    private record AbortSite(String innermostClass, String enclosingMethod, int abortOnMatch) {

        boolean matches(List<StackWalker.StackFrame> frames) {
            return frames.isEmpty() == false
                && outerSimpleName(frames.get(0).getClassName()).equals(innermostClass)
                && (enclosingMethod == null || frames.stream().anyMatch(frame -> frame.getMethodName().equals(enclosingMethod)));
        }

        @Override
        public String toString() {
            return enclosingMethod == null ? innermostClass : innermostClass + " within " + enclosingMethod;
        }
    }

    /**
     * Wraps every merge so that {@code isAborted()} marks the merge as aborted on the {@code site.abortOnMatch()}th poll
     * made from {@code site}.
     */
    private static class AbortingMergePolicy extends OneMergeWrappingMergePolicy {

        AbortingMergePolicy(AbortSite site) {
            super(new TieredMergePolicy(), toWrap -> new MergePolicy.OneMerge(toWrap) {
                private int matches;

                @Override
                public boolean isAborted() {
                    if (super.isAborted() == false && site.matches(vectorsFrames()) && ++matches == site.abortOnMatch()) {
                        setAborted();
                    }
                    return super.isAborted();
                }
            });
        }
    }

    /**
     * The frames from the vectors code on the current stack, innermost first, skipping this test.
     */
    private static List<StackWalker.StackFrame> vectorsFrames() {
        String thisTest = AbstractDiskBBQMergeAbortTestCase.class.getName();
        return StackWalker.getInstance()
            .walk(
                stack -> stack.filter(
                    frame -> frame.getClassName().startsWith(VECTORS_PACKAGE) && frame.getClassName().startsWith(thisTest) == false
                ).toList()
            );
    }

    private static String outerSimpleName(String className) {
        return className.substring(className.lastIndexOf('.') + 1).split("\\$")[0];
    }
}
