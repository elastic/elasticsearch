/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.vectors;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.index.codec.vectors.VectorTestUtils;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFSegmentScan;
import org.elasticsearch.index.codec.vectors.diskbbq.es95.ES950DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.lucene.store.ThreadConfinedArena;
import org.elasticsearch.test.ESTestCase;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

import static org.apache.lucene.index.VectorSimilarityFunction.DOT_PRODUCT;

/**
 * Threads ("parts") sharing an {@link IVFSegmentScan} must visit at least the posting lists of a single search, and so return
 * hits at least as good. They may visit a few more: each counts a list's entries only once it has taken it.
 */
public class IVFSegmentScanConcurrencyTests extends ESTestCase {

    private static final String FIELD = "v";
    private static final int K = 20;

    private static ExecutorService threads;

    @BeforeClass
    public static void startThreads() {
        threads = Executors.newFixedThreadPool(8);
    }

    @AfterClass
    public static void stopThreads() {
        terminate(threads);
        threads = null;
    }

    public void testPartsAtLeastMatchASinglePart() throws Exception {
        int dims = randomIntBetween(8, 64);
        float[] repeated = randomVector(dims);
        KnnVectorsFormat format = randomBoolean()
            ? new ES950DiskBBQVectorsFormat(64, randomIntBetween(2, 4))
            : new ESNextDiskBBQVectorsFormat(64, randomIntBetween(2, 4), null);
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, config(format))) {
            int numDocs = randomIntBetween(3_000, 8_000);
            for (int i = 0; i < numDocs; i++) {
                Document doc = new Document();
                // copies tie, and ties must break the same way however the work is split
                doc.add(new KnnFloatVectorField(FIELD, randomInt(4) == 0 ? repeated : randomVector(dims), DOT_PRODUCT));
                doc.add(new StringField("id", Integer.toString(i), Field.Store.NO));
                writer.addDocument(doc);
            }
            writer.forceMerge(1);
            if (randomBoolean()) { // after the merge, so the segment keeps them as deletes
                for (int i = 0; i < numDocs / 20; i++) {
                    writer.deleteDocuments(new Term("id", Integer.toString(randomInt(numDocs - 1))));
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                LeafReader leaf = getOnlyLeafReader(reader);
                warmUp(leaf, dims);
                for (int q = 0; q < 20; q++) {
                    float[] query = randomBoolean() ? repeated : randomVector(dims);
                    float visitRatio = randomBoolean() ? 0f : randomFloatBetween(0.01f, 0.3f, true);
                    Search search = new Search(leaf, query, randomAcceptBits(leaf), visitRatio, null);
                    Result alone = search.alone();
                    IVFSegmentScan scan = search.inParts(randomIntBetween(1, 8));
                    assertAtLeastAsGood(alone, result(scan));
                    assertFalse("the parts share the query quantized per centroid", scan.quantizedQueryCache().isEmpty());
                }
            }
        }
    }

    /**
     * A block of docs whose best score ties the collector's worst hit is still offered to it. The collector breaks the tie by
     * doc id, so which of the tied docs it keeps does not depend on which was visited first, as it would if the block were skipped.
     */
    public void testABlockThatTiesTheWorstHitIsOffered() throws Exception {
        int dims = randomIntBetween(32, 64);
        float[] repeated = randomVector(dims);
        KnnVectorsFormat format = randomBoolean()
            ? new ES950DiskBBQVectorsFormat(64, randomIntBetween(2, 4))
            : new ESNextDiskBBQVectorsFormat(64, randomIntBetween(2, 4), null);
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, config(format))) {
            for (int i = 0; i < 4_000; i++) {
                Document doc = new Document();
                // the copies score alike, and fill many blocks of their posting lists
                doc.add(new KnnFloatVectorField(FIELD, i % 4 == 0 ? repeated : randomVector(dims), DOT_PRODUCT));
                writer.addDocument(doc);
            }
            writer.forceMerge(1);
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                LeafReader leaf = getOnlyLeafReader(reader);
                int tiedBlocksOffered = 0;
                // several searches: compiled and interpreted code can round a score differently, and a tie needs equal scores
                for (int q = 0; q < 10; q++) {
                    // a single hit: once it is a copy, every later block of copies ties it
                    IVFKnnSearchStrategy strategy = new IVFKnnSearchStrategy(1f, 1, 1, null, QueryTransformCache.NONE, null);
                    TieCountingCollector collector = new TieCountingCollector(strategy);
                    strategy.setCollector(collector);
                    leaf.searchNearestVectors(FIELD, repeated, collector, acceptDocs(leaf, null));
                    tiedBlocksOffered += collector.tiedBlocksOffered;
                }
                assertTrue("no block that ties the worst hit was offered", tiedBlocksOffered > 0);
            }
        }
    }

    public void testNestedPartsAtLeastMatchASinglePart() throws Exception {
        int dims = randomIntBetween(8, 64);
        float[] repeated = randomVector(dims);
        KnnVectorsFormat format = new ES950DiskBBQVectorsFormat(64, randomIntBetween(2, 4));
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, config(format))) {
            int numParents = randomIntBetween(800, 2_000);
            for (int p = 0; p < numParents; p++) {
                List<Document> block = new ArrayList<>();
                // alike children tie; copies of one vector make parents tie too
                float[] alike = randomInt(3) == 0 ? null : randomInt(4) == 0 ? repeated : randomVector(dims);
                for (int c = randomIntBetween(1, 8); c > 0; c--) {
                    Document child = new Document();
                    child.add(new KnnFloatVectorField(FIELD, alike != null ? alike : randomVector(dims), DOT_PRODUCT));
                    block.add(child);
                }
                Document parent = new Document();
                parent.add(new StringField("docType", "_parent", Field.Store.NO));
                block.add(parent);
                writer.addDocuments(block);
            }
            writer.forceMerge(1);
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                LeafReader leaf = getOnlyLeafReader(reader);
                BitSet parents = new QueryBitSetProducer(new TermQuery(new Term("docType", "_parent"))).getBitSet(leaf.getContext());
                warmUp(leaf, dims);
                for (int q = 0; q < 20; q++) {
                    float[] query = randomBoolean() ? repeated : randomVector(dims);
                    // a small budget makes a search go on past it
                    float visitRatio = randomFrom(0f, 0.01f, 0.05f, 0.3f);
                    Search search = new Search(leaf, query, randomAcceptBits(leaf), visitRatio, parents);
                    Result alone = search.alone();
                    IVFSegmentScan scan = search.inParts(randomIntBetween(2, 8));
                    assertAtLeastAsGood(alone, result(scan));
                    assertFalse("the parts share the query quantized per centroid", scan.quantizedQueryCache().isEmpty());
                }
            }
        }
    }

    public void testAFailingPartFailsTheSearch() throws Exception {
        int dims = randomIntBetween(8, 32);
        try (Directory dir = newDirectory()) {
            indexSegment(dir, dims, 4_000);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                Search search = new Search(getOnlyLeafReader(reader), randomVector(dims), null, 1f, null);
                IVFSegmentScan scan = new IVFSegmentScan(4);
                search.plan(scan);
                List<AbstractMaxScoreKnnCollector> collectors = search.collectors(scan, 4);
                // submitted first, with dozens of posting lists to take: it does collect
                ((DelayingCollector) collectors.get(0)).failsOnFirstCollect = true;
                Exception e = expectThrows(ExecutionException.class, () -> search.run(collectors));
                assertTrue(e.getMessage(), e.getMessage().contains("injected"));
            }
        }
    }

    /** A part must be done with its collector before it records a posting list: once all are, another part may take its hits. */
    public void testHitsAreGatheredOnlyFromFinishedParts() throws Exception {
        int dims = randomIntBetween(8, 32);
        try (Directory dir = newDirectory()) {
            indexSegment(dir, dims, 4_000);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                LeafReader leaf = getOnlyLeafReader(reader);
                for (int q = 0; q < 10; q++) {
                    IVFSegmentScan scan = new IVFSegmentScan(4);
                    SharedMinCompetitiveScore cutoff = new SharedMinCompetitiveScore();
                    AtomicBoolean usedAfterItsHitsWereTaken = new AtomicBoolean();
                    List<StallingCollector> collectors = new ArrayList<>();
                    for (int p = 0; p < 4; p++) {
                        IVFKnnSearchStrategy strategy = new IVFKnnSearchStrategy(0.1f, K, K, cutoff, QueryTransformCache.NONE, scan);
                        collectors.add(new StallingCollector(K, strategy, usedAfterItsHitsWereTaken));
                        strategy.setCollector(collectors.get(p));
                    }
                    Search search = new Search(leaf, randomVector(dims), null, 0.1f, null);
                    search.plan(scan);
                    search.run(collectors);
                    assertNotNull("the parts searched the segment", scan.finalCollector());
                    assertFalse("a part used its collector after another part took its hits", usedAfterItsHitsWereTaken.get());
                }
            }
        }
    }

    /**
     * Parts prefetch one posting list each ahead of those they visit: on serverless a list is a possible download, so no more than
     * that. A posting list is visited if a visitor moved to its start.
     */
    public void testPartsPrefetchAtMostAListEachPastWhatTheyVisit() throws Exception {
        int dims = randomIntBetween(8, 64);
        Set<String> prefetched = ConcurrentHashMap.newKeySet();
        Set<String> sought = ConcurrentHashMap.newKeySet();
        try (Directory dir = newDirectory()) {
            indexSegment(dir, dims, randomIntBetween(4_000, 8_000));
            try (DirectoryReader reader = DirectoryReader.open(new PrefetchRecordingDirectory(dir, prefetched, sought))) {
                LeafReader leaf = getOnlyLeafReader(reader);
                warmUp(leaf, dims); // near-equal centroids are then ordered the same in every search
                for (int q = 0; q < 10; q++) {
                    // a small budget, so the segment has posting lists past it
                    float visitRatio = randomFloatBetween(0.01f, 0.1f, true);
                    Search search = new Search(leaf, randomVector(dims), randomAcceptBits(leaf), visitRatio, null);
                    int parts = randomIntBetween(1, 8);
                    Set<String> alone = prefetches(prefetched, sought, search::alone);
                    assertFalse("the search prefetches posting lists", alone.isEmpty());
                    Set<String> aloneNotVisited = notVisited(alone, sought);
                    Set<String> inParts = prefetches(prefetched, sought, () -> search.inParts(parts));
                    assertTrue(parts + " parts prefetch what a search on its own does", inParts.containsAll(alone));
                    // a search on its own is one list ahead when it stops, the parts one each
                    int more = notVisited(inParts, sought).size() - aloneNotVisited.size();
                    assertTrue(parts + " parts prefetched " + more + " lists more that they did not visit", more <= parts - 1);
                }
            }
        }
    }

    /** Before its parts start a scan has asked for one posting list per part, not for its whole budget. */
    public void testAScanPrefetchesAListPerPartBeforeItsPartsStart() throws Exception {
        int dims = randomIntBetween(8, 64);
        Set<String> prefetched = ConcurrentHashMap.newKeySet();
        try (Directory dir = newDirectory()) {
            indexSegment(dir, dims, randomIntBetween(4_000, 8_000));
            Directory recording = new PrefetchRecordingDirectory(dir, prefetched, ConcurrentHashMap.newKeySet());
            try (DirectoryReader reader = DirectoryReader.open(recording)) {
                // half the segment: a budget of dozens of posting lists
                Search search = new Search(getOnlyLeafReader(reader), randomVector(dims), null, 0.5f, null);
                int parts = randomIntBetween(2, 8);
                // whatever else planning prefetches is the same for one part
                int morePerPart = prefetchesWhilePlanning(prefetched, search, parts) - prefetchesWhilePlanning(prefetched, search, 1);
                assertEquals(parts + " parts", parts - 1, morePerPart);
            }
        }
    }

    private static int prefetchesWhilePlanning(Set<String> prefetched, Search search, int parts) throws Exception {
        IVFSegmentScan scan = new IVFSegmentScan(parts);
        return prefetches(prefetched, () -> search.plan(scan)).size();
    }

    private record Result(long visited, List<Integer> docs, List<Float> scores) {}

    /** One query of one segment, and the ways to run it. With {@code parents}, the segment holds nested docs. */
    private record Search(LeafReader leaf, float[] query, Bits accept, float visitRatio, BitSet parents) {

        Result alone() throws Exception {
            AbstractMaxScoreKnnCollector collector = collectors(null, 1).get(0);
            run(List.of(collector));
            return result(collector, collector.visitedCount());
        }

        /** As IVFParallelScan does: the scan is planned first, which visits no posting list, then the parts run. */
        IVFSegmentScan inParts(int parts) throws Exception {
            IVFSegmentScan scan = new IVFSegmentScan(parts);
            plan(scan);
            run(collectors(scan, parts));
            return scan;
        }

        /** Plans the scan as IVFParallelScan does before the parts start: on a thread of its own, straight from the reader. */
        void plan(IVFSegmentScan scan) throws Exception {
            KnnCollector collector = collectors(scan, 1).get(0);
            threads.submit(() -> {
                AbstractIVFKnnVectorQuery.postingListsReader(leaf, FIELD)
                    .planSegmentScan(FIELD, query, collector, acceptDocs(leaf, accept));
                return null;
            }).get(30, TimeUnit.SECONDS);
        }

        /** One collector per part; without a scan, of a single search. */
        List<AbstractMaxScoreKnnCollector> collectors(IVFSegmentScan scan, int parts) {
            List<AbstractMaxScoreKnnCollector> collectors = new ArrayList<>();
            for (int p = 0; p < parts; p++) {
                IVFKnnSearchStrategy strategy = new IVFKnnSearchStrategy(visitRatio, K, K, null, QueryTransformCache.NONE, scan);
                Random random = new Random(random().nextLong());
                collectors.add(
                    parents == null ? new DelayingCollector(K, strategy, random) : new DelayingNestedCollector(K, strategy, parents, random)
                );
                strategy.setCollector(collectors.get(p));
            }
            return collectors;
        }

        /** Runs a search per collector, each on a thread and in a {@link ThreadConfinedArena} of its own, as a leaf or part is. */
        void run(List<? extends KnnCollector> collectors) throws Exception {
            List<Future<?>> searches = new ArrayList<>();
            for (KnnCollector collector : collectors) {
                searches.add(threads.submit(() -> ThreadConfinedArena.withConfinedArena(() -> {
                    leaf.searchNearestVectors(FIELD, query, collector, acceptDocs(leaf, accept));
                    return null;
                })));
            }
            Exception failure = null;
            for (Future<?> search : searches) {
                try {
                    search.get(30, TimeUnit.SECONDS); // a search that never returns fails the test instead of hanging it
                } catch (ExecutionException e) {
                    failure = e;
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }

    private static Result result(IVFSegmentScan scan) {
        return result(scan.finalCollector(), scan.visitedCount());
    }

    /** Having visited at least as many vectors, as many hits or more, each scoring at least as well as the other's at its rank. */
    private static void assertAtLeastAsGood(Result alone, Result inParts) {
        String what = inParts + " against " + alone;
        assertTrue(what, inParts.visited() >= alone.visited() && inParts.scores().size() >= alone.scores().size());
        for (int rank = 0; rank < alone.scores().size(); rank++) {
            assertTrue(what, inParts.scores().get(rank) >= alone.scores().get(rank));
        }
    }

    private static Result result(KnnCollector collector, long visited) {
        List<Integer> docs = new ArrayList<>();
        List<Float> scores = new ArrayList<>();
        for (ScoreDoc hit : collector == null ? new ScoreDoc[0] : collector.topDocs().scoreDocs) {
            docs.add(hit.doc);
            scores.add(hit.score);
        }
        return new Result(visited, docs, scores);
    }

    /** Compiled and interpreted code can round a float sum differently, so search before comparing results bit for bit. */
    private static void warmUp(LeafReader leaf, int dims) throws Exception {
        for (int q = 0; q < 30; q++) {
            float visitRatio = randomBoolean() ? 0f : randomFloatBetween(0.01f, 0.3f, true);
            new Search(leaf, randomVector(dims), randomAcceptBits(leaf), visitRatio, null).inParts(randomIntBetween(1, 8));
        }
    }

    /** Runs the search, and returns the positions it prefetched; {@code sought} then holds those it moved to. */
    private static Set<String> prefetches(Set<String> prefetched, Set<String> sought, CheckedRunnable<Exception> search) throws Exception {
        sought.clear();
        return prefetches(prefetched, search);
    }

    /** The prefetched positions that were never moved to. */
    private static Set<String> notVisited(Set<String> prefetches, Set<String> sought) {
        Set<String> notVisited = new HashSet<>(prefetches);
        notVisited.removeAll(sought);
        return notVisited;
    }

    private static Set<String> prefetches(Set<String> prefetched, CheckedRunnable<Exception> search) throws Exception {
        prefetched.clear();
        search.run();
        return Set.copyOf(prefetched);
    }

    private static IndexWriterConfig config(KnnVectorsFormat format) {
        return newIndexWriterConfig().setCodec(TestUtil.alwaysKnnVectorsFormat(format));
    }

    private static void indexSegment(Directory dir, int dims, int docs) throws IOException {
        try (IndexWriter writer = new IndexWriter(dir, config(new ES950DiskBBQVectorsFormat(64, randomIntBetween(2, 4))))) {
            for (int i = 0; i < docs; i++) {
                Document doc = new Document();
                doc.add(new KnnFloatVectorField(FIELD, randomVector(dims), DOT_PRODUCT));
                writer.addDocument(doc);
            }
            writer.forceMerge(1);
        }
    }

    private static float[] randomVector(int dims) {
        return VectorTestUtils.randomNormalizedFloatVector(dims);
    }

    private static AcceptDocs acceptDocs(LeafReader leaf, Bits accept) {
        if (accept != null) {
            return new ESAcceptDocs.BitsAcceptDocs(accept, leaf.maxDoc());
        }
        return leaf.getLiveDocs() == null
            ? new ESAcceptDocs.ESAcceptDocsAll()
            : new ESAcceptDocs.BitsAcceptDocs(leaf.getLiveDocs(), leaf.maxDoc());
    }

    /** null (no filter), or a random 0.5% to 100% of the live docs. */
    private static Bits randomAcceptBits(LeafReader leaf) {
        if (randomBoolean()) {
            return null;
        }
        double selectivity = randomFrom(0.005, 0.05, 0.5, 1.0);
        FixedBitSet bits = new FixedBitSet(leaf.maxDoc());
        Bits live = leaf.getLiveDocs();
        for (int doc = 0; doc < leaf.maxDoc(); doc++) {
            if ((live == null || live.get(doc)) && random().nextDouble() < selectivity) {
                bits.set(doc);
            }
        }
        return bits;
    }

    private static final class PrefetchRecordingDirectory extends FilterDirectory {
        private final Set<String> prefetched;
        private final Set<String> sought;

        PrefetchRecordingDirectory(Directory in, Set<String> prefetched, Set<String> sought) {
            super(in);
            this.prefetched = prefetched;
            this.sought = sought;
        }

        @Override
        public IndexInput openInput(String name, IOContext context) throws IOException {
            return new PrefetchRecordingInput(name, 0, in.openInput(name, context), prefetched, sought);
        }
    }

    /** Records the positions in the file it prefetches, and those it moves to. */
    private static final class PrefetchRecordingInput extends FilterIndexInput {
        private final String file;
        private final long start; // where this input starts in the file
        private final Set<String> prefetched;
        private final Set<String> sought;

        PrefetchRecordingInput(String file, long start, IndexInput in, Set<String> prefetched, Set<String> sought) {
            super("PrefetchRecordingInput(" + in + ")", in);
            this.file = file;
            this.start = start;
            this.prefetched = prefetched;
            this.sought = sought;
        }

        @Override
        public void prefetch(long offset, long length) throws IOException {
            prefetched.add(file + "@" + (start + offset));
            in.prefetch(offset, length);
        }

        @Override
        public void seek(long pos) throws IOException {
            sought.add(file + "@" + (start + pos));
            in.seek(pos);
        }

        @Override
        public IndexInput slice(String sliceDescription, long offset, long length) throws IOException {
            return new PrefetchRecordingInput(file, start + offset, in.slice(sliceDescription, offset, length), prefetched, sought);
        }

        @Override
        public PrefetchRecordingInput clone() {
            return new PrefetchRecordingInput(file, start, in.clone(), prefetched, sought);
        }
    }

    /** Keeps one hit, and counts the blocks offered to it whose best score equals that hit's. */
    private static final class TieCountingCollector extends MaxScoreTopKnnCollector {
        int tiedBlocksOffered;

        TieCountingCollector(IVFKnnSearchStrategy strategy) {
            super(1, Long.MAX_VALUE, strategy);
        }

        @Override
        public int bulkCollect(int[] docs, float[] scores, int count, float bestScore) {
            if (bestScore == minCompetitiveSimilarity()) {
                tiedBlocksOffered++;
            }
            return super.bulkCollect(docs, scores, count, bestScore);
        }
    }

    /** Stalls while its score cutoff is read, and notes any use after its hits were taken out of it. */
    private static final class StallingCollector extends MaxScoreTopKnnCollector {
        private final AtomicBoolean usedAfterItsHitsWereTaken;
        private volatile boolean hitsTaken;

        StallingCollector(int k, IVFKnnSearchStrategy strategy, AtomicBoolean usedAfterItsHitsWereTaken) {
            super(k, Long.MAX_VALUE, strategy);
            this.usedAfterItsHitsWereTaken = usedAfterItsHitsWereTaken;
        }

        @Override
        public long getMinCompetitiveDocScore() {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            noteUse();
            return super.getMinCompetitiveDocScore();
        }

        @Override
        public int bulkCollect(int[] docs, float[] scores, int count, float bestScore) {
            noteUse();
            return super.bulkCollect(docs, scores, count, bestScore);
        }

        @Override
        public TopDocs unsortedTopK() {
            hitsTaken = true;
            return super.unsortedTopK();
        }

        private void noteUse() {
            if (hitsTaken) {
                usedAfterItsHitsWereTaken.set(true);
            }
        }
    }

    /** The nested collector, yielding at random like {@link DelayingCollector}. */
    private static final class DelayingNestedCollector extends DiversifyingNearestChildrenKnnCollector {
        private final Random random;

        DelayingNestedCollector(int k, IVFKnnSearchStrategy strategy, BitSet parents, Random random) {
            super(k, Integer.MAX_VALUE, strategy, parents);
            this.random = random;
        }

        @Override
        public boolean collect(int docId, float nodeScore) {
            if (random.nextInt(64) == 0) {
                Thread.yield();
            }
            return super.collect(docId, nodeScore);
        }
    }

    /** Yields at random, to vary which part takes which posting list. */
    private static final class DelayingCollector extends MaxScoreTopKnnCollector {
        private final Random random;
        volatile boolean failsOnFirstCollect;

        DelayingCollector(int k, IVFKnnSearchStrategy strategy, Random random) {
            super(k, Long.MAX_VALUE, strategy);
            this.random = random;
        }

        @Override
        public int bulkCollect(int[] docs, float[] scores, int count, float bestScore) {
            if (failsOnFirstCollect) {
                throw new IllegalStateException("injected failure");
            }
            if (random.nextInt(4) == 0) {
                Thread.yield();
            }
            return super.bulkCollect(docs, scores, count, bestScore);
        }
    }
}
