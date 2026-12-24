/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.engine;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.index.mapper.MapperServiceFactory;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.engine.LuceneChangesSnapshot;
import org.elasticsearch.index.engine.LuceneSyntheticSourceChangesSnapshot;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.SeqNoFieldMapper.SeqNoIndexOptions;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.mapper.VersionFieldMapper;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Measures replaying the history of a shard with {@link LuceneChangesSnapshot}, as ops-based peer
 * recovery does. The index is flushed in several segments and merged into one, so that when it is
 * sorted by {@code host} the sequence numbers inside a segment are spread across the whole range
 * of the segment instead of following the sort order.
 *
 * <p>Compare the {@code sortedByHost=true} and {@code sortedByHost=false} results: with a sort that
 * is unrelated to {@code _seq_no} the replay cost should stay close to the unsorted cost.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class ChangesSnapshotBenchmark {

    private static final String MAPPING = """
        { "_doc": { "properties": { "value": { "type": "keyword" } } } }
        """;
    private static final int NUM_SEGMENTS = 5;
    private static final int NUM_HOSTS = 64;

    @Param({ "1000000" })
    public int numDocs;

    @Param({ "200000" })
    public int replayedOps;

    @Param({ "true", "false" })
    public boolean sortedByHost;

    @Param({ "DOC_VALUES_ONLY", "POINTS_AND_DOC_VALUES" })
    public SeqNoIndexOptions seqNoIndexOptions;

    @Param({ "1024" })
    public int searchBatchSize;

    /** The approximate size of the stored {@code _source} of each document. */
    @Param({ "40" })
    public int sourceBytes;

    /** The number of unused sequence numbers left after every {@code gapEveryDocs} documents. */
    /**
     * Whether the source is rebuilt from doc values (as in logsdb and tsdb indices), and read by
     * {@link LuceneSyntheticSourceChangesSnapshot}, instead of being stored.
     */
    @Param({ "false" })
    public boolean syntheticSource;

    /**
     * The number of distinct values of the synthetic {@code value} field, or zero if every document
     * has its own value. Logs repeat their values, and unique values make every doc values lookup
     * decode a new block of the terms dictionary.
     */
    @Param({ "0" })
    public int valueCardinality;

    /**
     * The codec that writes the index: {@code lucene_default}, or the Elasticsearch {@code default}
     * or {@code best_compression}. Logsdb indices use {@code best_compression}, whose stored fields
     * blocks hold many more documents.
     */
    @Param({ "lucene_default" })
    public String codec;

    @Param({ "0" })
    public long gapSize;

    @Param({ "100000" })
    public int gapEveryDocs;

    private Path directoryPath;
    private Directory directory;
    private DirectoryReader reader;
    private MapperService mapperService;

    @Setup(Level.Trial)
    public void setUp() throws IOException {
        Settings.Builder settingsBuilder = Settings.builder().put(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey(), seqNoIndexOptions);
        if (CodecService.LUCENE_DEFAULT_CODEC.equals(codec) == false) {
            settingsBuilder.put(EngineConfig.INDEX_CODEC_SETTING.getKey(), codec);
        }
        if (syntheticSource) {
            settingsBuilder.put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), "synthetic")
                .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true);
        }
        mapperService = MapperServiceFactory.create(MAPPING, List.of(), settingsBuilder.build());
        directoryPath = Files.createTempDirectory("changes-snapshot-benchmark");
        directory = new MMapDirectory(directoryPath);
        IndexWriterConfig config = new IndexWriterConfig();
        config.setCodec(new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null).codec(codec));
        int docsPerSegment = numDocs / NUM_SEGMENTS;
        config.setMaxBufferedDocs(docsPerSegment);
        config.setRAMBufferSizeMB(1024);
        if (sortedByHost) {
            config.setIndexSort(new Sort(new SortField("host", SortField.Type.LONG)));
        }
        Random random = new Random(42);
        byte[][] valuePool = new byte[valueCardinality][];
        for (int i = 0; i < valuePool.length; i++) {
            valuePool[i] = randomSource(random);
        }
        SeqNoFieldMapper.SequenceIDFields seqID = SeqNoFieldMapper.SequenceIDFields.emptySeqID(seqNoIndexOptions);
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            for (int doc = 0; doc < numDocs; doc++) {
                long seqNo = seqNoOfDoc(doc);
                LuceneDocument document = new LuceneDocument();
                document.add(new StringField(IdFieldMapper.NAME, Uid.encodeId(Long.toString(seqNo)), Field.Store.YES));
                document.add(new NumericDocValuesField(VersionFieldMapper.NAME, 1));
                document.add(new NumericDocValuesField("host", random.nextInt(NUM_HOSTS)));
                seqID.set(seqNo, 1);
                seqID.addFields(document);
                if (syntheticSource) {
                    byte[] source = valuePool.length == 0 ? randomSource(random) : valuePool[random.nextInt(valuePool.length)];
                    document.add(new SortedSetDocValuesField("value", new BytesRef(source, 10, sourceBytes)));
                    document.add(new NumericDocValuesField(SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME, source.length));
                } else {
                    document.add(new StoredField(SourceFieldMapper.NAME, randomSource(random)));
                }
                writer.addDocument(document);
            }
            writer.forceMerge(1);
            writer.commit();
        }
        reader = DirectoryReader.open(directory);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        IOUtils.close(reader, directory);
        try (Stream<Path> files = Files.walk(directoryPath)) {
            files.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
        }
    }

    /** Random letters, so that the stored fields do not compress away to nothing. */
    private byte[] randomSource(Random random) {
        byte[] source = new byte[sourceBytes];
        for (int i = 0; i < source.length; i++) {
            source[i] = (byte) ('a' + random.nextInt(26));
        }
        byte[] prefix = "{\"value\":\"".getBytes(StandardCharsets.UTF_8);
        byte[] json = new byte[prefix.length + source.length + 2];
        System.arraycopy(prefix, 0, json, 0, prefix.length);
        System.arraycopy(source, 0, json, prefix.length, source.length);
        json[json.length - 2] = '"';
        json[json.length - 1] = '}';
        return json;
    }

    private long seqNoOfDoc(int doc) {
        return doc + (doc / gapEveryDocs) * gapSize;
    }

    private Translog.Snapshot newSnapshot(Engine.Searcher searcher, long fromSeqNo, long toSeqNo) throws IOException {
        if (syntheticSource) {
            return new LuceneSyntheticSourceChangesSnapshot(
                mapperService,
                searcher,
                searchBatchSize,
                RecoverySettings.DEFAULT_CHUNK_SIZE.getBytes(),
                fromSeqNo,
                toSeqNo,
                false,
                false,
                RecoverySettings.DEFAULT_MAX_PRELOADED_SOURCE_SIZE.getBytes(),
                NoopCircuitBreaker.INSTANCE
            );
        }
        return new LuceneChangesSnapshot(
            mapperService,
            searcher,
            searchBatchSize,
            fromSeqNo,
            toSeqNo,
            false,
            true,
            false,
            RecoverySettings.DEFAULT_MAX_PRELOADED_SOURCE_SIZE.getBytes(),
            NoopCircuitBreaker.INSTANCE
        );
    }

    @Benchmark
    public void replay(Blackhole blackhole) throws IOException {
        Engine.Searcher searcher = new Engine.Searcher(
            "benchmark",
            reader,
            IndexSearcher.getDefaultSimilarity(),
            null,
            IndexSearcher.getDefaultQueryCachingPolicy(),
            () -> {}
        );
        long fromSeqNo = seqNoOfDoc(numDocs - replayedOps);
        long toSeqNo = seqNoOfDoc(numDocs - 1);
        try (var snapshot = newSnapshot(searcher, fromSeqNo, toSeqNo)) {
            Translog.Operation op;
            while ((op = snapshot.next()) != null) {
                blackhole.consume(op);
            }
        }
    }
}
