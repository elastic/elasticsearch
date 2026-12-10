/*
 * @notice
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * a copy and modification from Lucene util
 * Modifications copyright (C) 2025 Elasticsearch B.V.
 */

package org.elasticsearch.test.knn;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.ConcurrentMergeScheduler;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.Sort;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.NativeFSLockFactory;
import org.apache.lucene.store.ReadAdvice;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.PrintStreamInfoStream;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.StandardIOBehaviorHint;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.Mapping;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.MappingParserContext;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.store.FsDirectoryFactory;
<<<<<<< HEAD
import org.elasticsearch.script.ScriptCompiler;
=======
import org.elasticsearch.index.store.ShardCodecStateDirectory;
>>>>>>> 9a2f63eaee38cbe1f71c5f8938bde408c197b3ba

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static org.elasticsearch.test.knn.KnnIndexTester.logger;

public class KnnIndexer {
    public static final String ID_FIELD = "id";
    public static final String VECTOR_FIELD = "vector";
    public static final String PARTITION_ID_FIELD = "partition_id";

    private final List<Path> docsPath;
    private final Path indexPath;
    private final VectorEncoding vectorEncoding;
    private int dim;
    private final VectorSimilarityFunction similarityFunction;
    private final boolean normalizeVectors;
    private final Codec codec;
    private final int numDocs;
    private final int numIndexThreads;
    private final MergePolicy mergePolicy;
    private final double writerBufferSizeInMb;
    private final int writerMaxBufferedDocs;

    KnnIndexer(
        List<Path> docsPath,
        Path indexPath,
        Codec codec,
        int numIndexThreads,
        VectorEncoding vectorEncoding,
        int dim,
        VectorSimilarityFunction similarityFunction,
        boolean normalizeVectors,
        int numDocs,
        MergePolicy mergePolicy,
        double writerBufferSizeInMb,
        int writerMaxBufferedDocs
    ) {
        this.docsPath = docsPath;
        this.indexPath = indexPath;
        this.codec = codec;
        this.numIndexThreads = numIndexThreads;
        this.vectorEncoding = vectorEncoding;
        this.dim = dim;
        this.similarityFunction = similarityFunction;
        this.normalizeVectors = normalizeVectors;
        this.numDocs = numDocs;
        this.mergePolicy = mergePolicy;
        this.writerBufferSizeInMb = writerBufferSizeInMb;
        this.writerMaxBufferedDocs = writerMaxBufferedDocs;
    }

    void createIndex(KnnIndexTester.Results result) throws IOException, InterruptedException, ExecutionException {
        try (Directory dir = getDirectory(indexPath)) {
            createIndex(result, dir);
        }
    }

    void createIndex(KnnIndexTester.Results result, Directory dir) throws IOException, InterruptedException, ExecutionException {
        try (
            IndexVectorReader.MultiFileVectorReader reader = IndexVectorReader.MultiFileVectorReader.create(
                docsPath,
                dim,
                vectorEncoding,
                numDocs,
                normalizeVectors
            )
        ) {
            this.dim = reader.dim();
            createIndex(result, dir, reader, new DefaultDocumentFactory(), reader.totalDocs(), null);
        }
    }

    /**
     * Core indexing method that uses the provided vector reader and document factory to build the index.
     */
    void createIndex(
        KnnIndexTester.Results result,
        Directory dir,
        IndexVectorReader vectorReader,
        DocumentFactory documentFactory,
        int totalDocs,
        Sort indexSort
    ) throws IOException, InterruptedException, ExecutionException {
        if (dim <= 0 && vectorReader instanceof IndexVectorReader.MultiFileVectorReader mfr) {
            this.dim = mfr.dim();
        }
        if (dim <= 0) {
            throw new IllegalArgumentException("dimensions must be specified for generated data");
        }
        FieldType fieldType = switch (vectorEncoding) {
            case BYTE -> KnnByteVectorField.createFieldType(dim, similarityFunction);
            case FLOAT32 -> KnnFloatVectorField.createFieldType(dim, similarityFunction);
            case FLOAT16 -> throw new IllegalStateException("IEEE FLOAT16 is not supported");
        };
        logger.debug(
            "KnnIndexer: using codec={}, vectorEncoding={}, dim={}, similarityFunction={}, normalizeVectors={}",
            codec.getName(),
            vectorEncoding,
            dim,
            similarityFunction,
            normalizeVectors
        );

        if (Files.exists(indexPath)) {
            logger.debug("KnnIndexer: existing index at {}", indexPath);
        } else {
            Files.createDirectories(indexPath);
        }

        long start = System.nanoTime();
        AtomicInteger numDocsIndexed = new AtomicInteger();
        IndexWriterConfig iwc = createIndexWriterConfig(indexSort);
        try (IndexWriter iw = new IndexWriter(dir, iwc)) {
            try (ExecutorService exec = Executors.newFixedThreadPool(numIndexThreads, r -> new Thread(r, "KnnIndexer-Thread"))) {
                List<Future<?>> futures = new ArrayList<>();
                for (int i = 0; i < numIndexThreads; i++) {
                    futures.add(
                        exec.submit(
                            new IndexerThread(iw, vectorReader, vectorEncoding, fieldType, documentFactory, numDocsIndexed, totalDocs)
                        )
                    );
                }
                for (Future<?> future : futures) {
                    future.get();
                }
            }
            logger.info("KnnIndexer: indexed {} documents", totalDocs);
            iw.commit();
            ConcurrentMergeScheduler cms = (ConcurrentMergeScheduler) iwc.getMergeScheduler();
            cms.sync();
        }

        long elapsed = System.nanoTime() - start;
        logger.debug("Indexing took {} ms for {} docs", TimeUnit.NANOSECONDS.toMillis(elapsed), totalDocs);
        result.indexTimeMS = TimeUnit.NANOSECONDS.toMillis(elapsed);
        result.numDocs = totalDocs;
    }

    void deleteDocuments(Directory dir, KnnIndexTester.Results result, int totalDocs, int numDeletedDocs, long deleteSeed)
        throws IOException {
        IndexWriterConfig iwc = new IndexWriterConfig();
        iwc.setCodec(codec);
        iwc.setMergePolicy(NoMergePolicy.INSTANCE);
        try (IndexWriter iw = new IndexWriter(dir, iwc)) {
            int[] docIds = new int[totalDocs];
            for (int i = 0; i < totalDocs; i++) {
                docIds[i] = i;
            }
            Random random = new Random(deleteSeed);
            for (int i = 0; i < numDeletedDocs; i++) {
                int j = i + random.nextInt(totalDocs - i);
                int tmp = docIds[i];
                docIds[i] = docIds[j];
                docIds[j] = tmp;
            }
            for (int i = 0; i < numDeletedDocs; i++) {
                iw.deleteDocuments(new Term(ID_FIELD, Integer.toString(docIds[i])));
            }
            logger.info("KnnIndexer: deleted {} of {} documents (delete_seed={})", numDeletedDocs, totalDocs, deleteSeed);
            result.numDeletedDocs = numDeletedDocs;
        }
    }

    void deleteDocuments(KnnIndexTester.Results result, int totalDocs, int numDeletedDocs, long deleteSeed) throws IOException {
        try (Directory dir = getDirectory(indexPath)) {
            deleteDocuments(dir, result, totalDocs, numDeletedDocs, deleteSeed);
        }
    }

    private IndexWriterConfig createIndexWriterConfig(Sort indexSort) {
        IndexWriterConfig iwc = new IndexWriterConfig().setOpenMode(IndexWriterConfig.OpenMode.CREATE);
        iwc.setCodec(codec);
        iwc.setMaxBufferedDocs(writerMaxBufferedDocs);
        iwc.setRAMBufferSizeMB(writerBufferSizeInMb);
        iwc.setUseCompoundFile(false);
        if (mergePolicy != null) {
            iwc.setMergePolicy(mergePolicy);
        }
        iwc.setMaxFullFlushMergeWaitMillis(0);
        if (indexSort != null) {
            iwc.setIndexSort(indexSort);
        }
        iwc.setInfoStream(new PrintStreamInfoStream(System.out) {
            @Override
            public boolean isEnabled(String component) {
                return Objects.equals(component, "IVF");
            }
        });
        return iwc;
    }

    void forceMerge(KnnIndexTester.Results results, int maxNumSegments, Sort indexSort) throws Exception {
        try (Directory dir = getDirectory(indexPath)) {
            forceMerge(results, maxNumSegments, dir, indexSort);
        }
    }

    void forceMerge(KnnIndexTester.Results results, int maxNumSegments, Directory dir, Sort indexSort) throws Exception {
        IndexWriterConfig iwc = new IndexWriterConfig().setOpenMode(IndexWriterConfig.OpenMode.APPEND);
        if (indexSort != null) {
            iwc.setIndexSort(indexSort);
        }
        iwc.setInfoStream(new PrintStreamInfoStream(System.out) {
            @Override
            public boolean isEnabled(String component) {
                return Objects.equals(component, "IVF");
            }
        });
        iwc.setCodec(codec);
        iwc.setUseCompoundFile(false);
        logger.info("KnnIndexer: forceMerge in {} into {} segments", indexPath, maxNumSegments);
        long startNS = System.nanoTime();
        try (IndexWriter iw = new IndexWriter(dir, iwc)) {
            iw.forceMerge(maxNumSegments);
        }
        long endNS = System.nanoTime();
        long elapsedNSec = (endNS - startNS);
        logger.info("forceMerge took {} ms", TimeUnit.NANOSECONDS.toMillis(elapsedNSec));
        results.forceMergeTimeMS = TimeUnit.NANOSECONDS.toMillis(elapsedNSec);
    }

    static Directory getDirectory(Path indexPath) throws IOException {
        return getDirectory(indexPath, false);
    }

    /**
     * @param onDiskRescore whether searches rescore the vector field from disk, as {@code on_disk_rescore} in its mapping says
     */
    static Directory getDirectory(Path indexPath, boolean onDiskRescore) throws IOException {
        Directory dir = FSDirectory.open(indexPath);
        if (dir instanceof MMapDirectory mmapDir) {
            mmapDir.setReadAdvice(getReadAdviceFunc()); // enable madvise
<<<<<<< HEAD
            MappingLookup mapping = vectorFieldMapping(onDiskRescore);
            return new FsDirectoryFactory.HybridDirectory(NativeFSLockFactory.INSTANCE, mmapDir, 64, () -> mapping);
=======
            dir = new FsDirectoryFactory.HybridDirectory(NativeFSLockFactory.INSTANCE, mmapDir, 64);
>>>>>>> 9a2f63eaee38cbe1f71c5f8938bde408c197b3ba
        }
        // per-shard codec state, as a shard's Store provides it; each call starts with empty state, as a shard does when it opens
        return ShardCodecStateDirectory.wrap(dir);
    }

    /** A mapping holding only the vector field, as a disk BBQ field with the given {@code on_disk_rescore}. */
    private static MappingLookup vectorFieldMapping(boolean onDiskRescore) {
        Map<String, Object> indexOptions = new HashMap<>(Map.of("on_disk_rescore", onDiskRescore));
        FieldMapper mapper = new DenseVectorFieldMapper.Builder(
            VECTOR_FIELD,
            IndexVersion.current(),
            IndexMode.STANDARD,
            false,
            true,
            List.of(),
            false
        ).indexOptions(
            DenseVectorFieldMapper.VectorIndexType.BBQ_DISK.parseIndexOptions(VECTOR_FIELD, indexOptions, mappingParserContext(), true)
        ).build(MapperBuilderContext.root(false, false));
        return MappingLookup.fromMappers(Mapping.EMPTY, List.of(mapper), List.of(), IndexMode.STANDARD);
    }

    /** The parser context index options are parsed with: only the index version created is read. */
    private static MappingParserContext mappingParserContext() {
        IndexMetadata metadata = IndexMetadata.builder("knn")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            )
            .build();
        return new MappingParserContext(
            null,
            null,
            null,
            IndexVersion.current(),
            TransportVersion::current,
            f -> true,
            null,
            ScriptCompiler.NONE,
            null,
            new IndexSettings(metadata, Settings.EMPTY),
            null,
            null
        );
    }

    /**
     * Opens a frozen (searchable snapshot) directory for the given index path.
     */
    static Directory openFrozenDirectory(Path indexPath) throws IOException {
        Path workPath = indexPath.resolveSibling(indexPath.getFileName() + ".snap_work");
        Files.createDirectories(workPath);
        logger.info("Opening frozen snapshot directory for index at {} with work path {}", indexPath, workPath);
        return openSearchableSnapshotDirectory(indexPath, workPath);
    }

    /**
     * Creates a directory backed by searchable snapshot infrastructure, wrapping an existing
     * Lucene index on disk. Loaded via reflection because the factory resides in the
     * searchable-snapshots test artifact (unnamed module) which cannot be directly referenced
     * from this named module ({@code org.elasticsearch.test.knn}).
     */
    private static Directory openSearchableSnapshotDirectory(Path indexPath, Path workPath) throws IOException {
        try {
            Class<?> factoryClass = Class.forName("org.elasticsearch.xpack.searchablesnapshots.store.SearchableSnapshotDirectoryFactory");
            var method = factoryClass.getMethod("newDirectoryFromIndex", Path.class, Path.class);
            return (Directory) method.invoke(null, indexPath, workPath);
        } catch (Exception e) {
            throw new IOException(
                "Failed to create searchable snapshot directory. Ensure the searchable-snapshots test artifact is on the classpath.",
                e
            );
        }
    }

    /**
     * Opens a stateless directory for the given index path.
     */
    static Directory openStatelessDirectory(Path indexPath) throws IOException {
        Path workPath = indexPath.resolveSibling(indexPath.getFileName() + ".stateless_work");
        Files.createDirectories(workPath);
        logger.info("Opening stateless directory for index at {} with work path {}", indexPath, workPath);
        return newStatelessDirectory(indexPath, workPath);
    }

    /**
     * Creates a directory backed by stateless infrastructure, from an existing
     * Lucene index on disk. Loaded via reflection because the factory resides in the
     * stateless test artifact (unnamed module) which cannot be directly referenced
     * from this named module ({@code org.elasticsearch.test.knn}).
     */
    private static Directory newStatelessDirectory(Path indexPath, Path workPath) throws IOException {
        try {
            Class<?> factoryClass = Class.forName("org.elasticsearch.xpack.stateless.lucene.StatelessDirectoryFactory");
            Settings searchNodeSettings = Settings.builder().putList("node.roles", "search").build();
            var method = factoryClass.getMethod("newSearchDirectory", Path.class, Path.class, Settings.class);
            return (Directory) method.invoke(null, indexPath, workPath, searchNodeSettings);
        } catch (Exception e) {
            throw new IOException("Failed to create stateless directory. Ensure the stateless test artifact is on the classpath.", e);
        }
    }

    /**
     * Opens a stateless <em>indexing-node</em> directory for the given index path. Files are written locally and never
     * uploaded, so every reopen reads from the local copy. This is the read path a stateless indexing node takes when a merge
     * reopens a segment file it has just written for scoring.
     * <p>
     * The index is always built from scratch: the underlying directory only tracks the files it creates itself, so
     * {@code indexPath} is wiped when the directory is opened. This is why the {@code stateless-index} directory type
     * requires {@code reindex: true}.
     */
    static Directory openStatelessIndexDirectory(Path indexPath) throws IOException {
        Path workPath = indexPath.resolveSibling(indexPath.getFileName() + ".stateless_index_work");
        Files.createDirectories(workPath);
        logger.info("Opening stateless index directory for index at {} with work path {}", indexPath, workPath);
        return newStatelessIndexDirectory(indexPath, workPath);
    }

    /**
     * Creates a directory backed by stateless indexing-node infrastructure. Loaded via reflection for the same reason as
     * {@link #newStatelessDirectory}.
     */
    private static Directory newStatelessIndexDirectory(Path indexPath, Path workPath) throws IOException {
        try {
            Class<?> factoryClass = Class.forName("org.elasticsearch.xpack.stateless.lucene.StatelessDirectoryFactory");
            var method = factoryClass.getMethod("newIndexDirectory", Path.class, Path.class);
            return (Directory) method.invoke(null, indexPath, workPath);
        } catch (Exception e) {
            throw new IOException("Failed to create stateless index directory. Ensure the stateless test artifact is on the classpath.", e);
        }
    }

    static void logStatelessCacheStats(Directory dir, String label) {
        try {
            Class<?> factoryClass = Class.forName("org.elasticsearch.xpack.stateless.lucene.StatelessDirectoryFactory");
            var method = factoryClass.getMethod("logCacheStats", Directory.class, String.class);
            method.invoke(null, dir, label);
        } catch (Exception e) {
            logger.warn("Failed to log stateless cache stats", e);
        }
    }

    private static BiFunction<String, IOContext, Optional<ReadAdvice>> getReadAdviceFunc() {
        return (name, context) -> {
            if (context.hints().contains(StandardIOBehaviorHint.INSTANCE) || name.endsWith(".cfs")) {
                return Optional.of(ReadAdvice.NORMAL);
            }
            return FsDirectoryFactory.getReadAdviceFunc().apply(name, context);
        };
    }

    /**
     * Creates a document from a vector field and document ordinal.
     */
    public interface DocumentFactory {
        Document createDocument(IndexableField vectorField, int docOrd);
    }

    /**
     * A {@link DocumentFactory} that creates documents with just a vector and a stored ID.
     */
    public static class DefaultDocumentFactory implements DocumentFactory {
        @Override
        public Document createDocument(IndexableField vectorField, int docOrd) {
            Document doc = new Document();
            doc.add(vectorField);
            doc.add(new StringField(ID_FIELD, Integer.toString(docOrd), Field.Store.YES));
            return doc;
        }
    }

    /**
     * A {@link DocumentFactory} that creates documents with a vector, stored ID, and partition fields.
     */
    public static class PartitionDocumentFactory implements DocumentFactory {
        private final String[] docPartitionIds;
        private final int[] docOrdinals;
        private final boolean sliced;

        public PartitionDocumentFactory(String[] docPartitionIds, int[] docOrdinals, boolean sliced) {
            this.docPartitionIds = docPartitionIds;
            this.docOrdinals = docOrdinals;
            this.sliced = sliced;
        }

        @Override
        public Document createDocument(IndexableField vectorField, int docOrd) {
            Document doc = new Document();
            doc.add(vectorField);
            doc.add(new StringField(ID_FIELD, Integer.toString(docOrdinals[docOrd]), Field.Store.YES));
            final String partitionId = docPartitionIds[docOrd];
            doc.add(SortedDocValuesField.indexedField(PARTITION_ID_FIELD, new BytesRef(partitionId)));
            if (sliced) {
                doc.add(SortedDocValuesField.indexedField(SliceIndexing.SLICE_KEY_FIELD_NAME, SliceIndexing.encodeSliceKey(partitionId)));
            }
            return doc;
        }
    }

    static class IndexerThread implements Runnable {
        private final IndexWriter iw;
        private final IndexVectorReader vectorReader;
        private final VectorEncoding vectorEncoding;
        private final FieldType fieldType;
        private final DocumentFactory documentFactory;
        private final AtomicInteger numDocsIndexed;
        private final int numDocsToIndex;

        IndexerThread(
            IndexWriter iw,
            IndexVectorReader vectorReader,
            VectorEncoding vectorEncoding,
            FieldType fieldType,
            DocumentFactory documentFactory,
            AtomicInteger numDocsIndexed,
            int numDocsToIndex
        ) {
            this.iw = iw;
            this.vectorReader = vectorReader;
            this.vectorEncoding = vectorEncoding;
            this.fieldType = fieldType;
            this.documentFactory = documentFactory;
            this.numDocsIndexed = numDocsIndexed;
            this.numDocsToIndex = numDocsToIndex;
        }

        @Override
        public void run() {
            try {
                int idx;
                while ((idx = numDocsIndexed.getAndIncrement()) < numDocsToIndex) {

                    record Indexed(IndexableField field, int ordinal) {}
                    Indexed indexed = switch (vectorEncoding) {
                        case BYTE -> {
                            var ov = vectorReader.nextByteVector();
                            yield new Indexed(new KnnByteVectorField(VECTOR_FIELD, ov.vector(), fieldType), ov.ordinal());
                        }
                        case FLOAT32 -> {
                            var ov = vectorReader.nextFloatVector();
                            yield new Indexed(new KnnFloatVectorField(VECTOR_FIELD, ov.vector(), fieldType), ov.ordinal());
                        }
                        case FLOAT16 -> throw new IllegalStateException("IEEE FLOAT16 is not supported");
                    };

                    Document doc = documentFactory.createDocument(indexed.field(), indexed.ordinal());
                    iw.addDocument(doc);

                    if ((idx + 1) % 25000 == 0) {
                        logger.debug("Done indexing {} documents.", idx + 1);
                    }
                }
            } catch (IOException ioe) {
                throw new UncheckedIOException(ioe);
            }
        }
    }
}
