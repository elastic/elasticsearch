/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.compute.operator;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Sort;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneTopNSourceOperator;
import org.elasticsearch.compute.lucene.query.SharedSortBound;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortParser;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.analysis.LowercaseNormalizer;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.cache.bitset.BitsetFilterCache;
import org.elasticsearch.index.cache.query.TrivialQueryCachingPolicy;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MapperMetrics;
import org.elasticsearch.index.mapper.MapperRegistry;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.TermsQueryBuilder;
import org.elasticsearch.index.search.stats.SearchStatsSettings;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.index.similarity.SimilarityService;
import org.elasticsearch.indices.IndicesModule;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptCompiler;
import org.elasticsearch.script.ScriptContext;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.index.EsqlIndexSortParser;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Runs the ES|QL Lucene top N source ({@code FROM idx | WHERE ... | SORT @timestamp | LIMIT n}) over an index built with the
 * mapping, codec and index sort of an index mode.
 * <p>
 *     Indices are written once under {@code java.io.tmpdir} and reused by the forks with the same index parameters.
 * </p>
 */
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 7, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Thread)
@Fork(1)
public class LuceneTopNSourceBenchmark {
    static {
        BenchmarkLogging.configure();
        IndexSortParser.init(new EsqlIndexSortParser());
    }

    private static final String TIMESTAMP = "@timestamp";
    private static final String HOST = "host.name";
    private static final String STATUS = "status";
    private static final long START = 1_704_067_200_000L; // 2024-01-01T00:00:00Z
    private static final long DAY = TimeUnit.DAYS.toMillis(1);
    private static final int HOSTS = 1000;
    /** Bumped whenever the generated data changes, so stale indices are rebuilt. */
    private static final int DATA_VERSION = 11;

    private static final BlockFactory BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(new NoopCircuitBreaker("none"))
        .build();

    @Param({ "logsdb", "standard", "logsdb_columnar" })
    public String mode;

    /**
     * {@code none} is only valid in the {@code standard} mode, so it isn't a default.
     */
    @Param({ "host", "timestamp", "bucket" })
    public String indexSort;

    @Param({ "append", "shuffled" })
    public String timestamps;

    @Param({ "1", "10" })
    public int segments;

    @Param({ "1000000" })
    public int docs;

    @Param({ "desc", "asc" })
    public String order;

    @Param({ "1", "10", "100", "1000", "10000", "100000" })
    public int limit;

    /**
     * {@code range} keeps the middle half of the day, {@code terms} five hosts.
     */
    @Param({ "match_all", "range", "terms" })
    public String query;

    @Param({ "1", "4" })
    public int drivers;

    /**
     * {@code true} enables the data stream timestamp mapper, which lets an ascending sort on {@code @timestamp} of a match-all query
     * read only the tail of each segment of an index sorted descending.
     */
    @Param({ "false", "true" })
    public String dataStream;

    /**
     * The field to sort on: {@code timestamp}, or {@code status}, a long with a few values of which one covers most documents.
     */
    @Param({ "timestamp" })
    public String sortField;

    private Directory directory;
    private DirectoryReader reader;
    private MapperService mapperService;
    private ShardContext shardContext;
    private Query luceneQuery;
    private List<SortBuilder<?>> sorts;

    @Setup
    public void setup() throws IOException {
        mapperService = mapperService(mode, indexSort, dataStream.equals("true"));
        Path path = Path.of(System.getProperty("java.io.tmpdir"), "lucene-topn-bench", indexKey());
        // Benchmark threads with the same parameters share the index
        synchronized (LuceneTopNSourceBenchmark.class) {
            if (Files.exists(path.resolve("done")) == false) {
                IOUtils.rm(path);
                Files.createDirectories(path);
                try (Directory dir = FSDirectory.open(path)) {
                    writeIndex(dir, mapperService, docs, segments, timestamps.equals("shuffled"));
                }
                Files.writeString(path.resolve("done"), "");
            }
        }
        directory = FSDirectory.open(path);
        reader = DirectoryReader.open(directory);
        IndexSearcher searcher = new ContextIndexSearcher(
            reader,
            IndexSearcher.getDefaultSimilarity(),
            null,
            TrivialQueryCachingPolicy.NEVER,
            false
        );
        SearchExecutionContext ctx = searchExecutionContext(mapperService, searcher);
        shardContext = new EsPhysicalOperationProviders.DefaultShardContext(0, () -> {}, ctx, AliasFilter.EMPTY);
        luceneQuery = queryBuilder(query).toQuery(ctx);
        FieldSortBuilder sort = sortField.equals("status")
            ? new FieldSortBuilder(STATUS).unmappedType("long")
            : new FieldSortBuilder(TIMESTAMP).unmappedType("date");
        // ES|QL puts nulls first when sorting descending and last when ascending
        if (order.equals("desc")) {
            sort.order(SortOrder.DESC).missing("_first");
        } else {
            sort.order(SortOrder.ASC).missing("_last");
        }
        sorts = List.of(sort);
    }

    @TearDown
    public void tearDown() throws IOException {
        IOUtils.close(reader, directory, mapperService);
    }

    @Benchmark
    public long run() {
        long rows = 0;
        for (Page page : collect()) {
            rows += page.getPositionCount();
            page.releaseBlocks();
        }
        return rows;
    }

    /**
     * Runs every driver of the request one after the other and returns all the pages they emit.
     */
    private List<Page> collect() {
        LuceneTopNSourceOperator.Factory factory = new LuceneTopNSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shardContext),
            c -> List.of(new LuceneSliceQueue.QueryAndTags(luceneQuery, List.of())),
            DataPartitioning.AUTO,
            LuceneTopNSourceOperator.autoStrategy(sorts, false, LuceneSliceQueue.MIN_DOCS_PER_SLICE),
            drivers,
            Math.max(1, Math.min(limit, 10_000)),
            limit,
            sorts,
            Long.BYTES,
            false,
            () -> 0,
            QueryWarnings.NOOP,
            new SharedSortBound(sorts.size())
        );
        // Like a node, create the operators of every driver before any of them runs
        List<SourceOperator> operators = new ArrayList<>(drivers);
        try {
            for (int d = 0; d < drivers; d++) {
                operators.add(factory.get(new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, BLOCK_FACTORY, null)));
            }
            List<Page> pages = new ArrayList<>();
            for (SourceOperator operator : operators) {
                while (operator.isFinished() == false) {
                    Page page = operator.getOutput();
                    if (page != null) {
                        pages.add(page);
                    }
                }
            }
            return pages;
        } finally {
            Releasables.close(operators);
        }
    }

    private String indexKey() {
        return String.format(Locale.ROOT, "v%d-%s-%s-%s-%d-%d-%s", DATA_VERSION, mode, indexSort, timestamps, segments, docs, dataStream);
    }

    private static MapperService mapperService(String mode, String indexSort, boolean dataStream) {
        Settings.Builder settings = Settings.builder()
            .put("index.number_of_replicas", 0)
            .put("index.number_of_shards", 1)
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put(IndexSettings.MODE.getKey(), mode);
        switch (indexSort) {
            case "none" -> {
                if (mode.equals("standard") == false) {
                    throw new IllegalArgumentException("index mode [" + mode + "] always sorts");
                }
            }
            case "timestamp" -> settings.put("index.sort", "@timestamp DESC");
            case "bucket" -> settings.put("index.sort", "DATE_TRUNC(1 hour, @timestamp) DESC, host.name, @timestamp DESC");
            case "host" -> settings.put("index.sort", "host.name, @timestamp DESC");
            default -> throw new IllegalArgumentException("unknown index sort [" + indexSort + "]");
        }
        Settings built = settings.build();
        IndexMetadata meta = IndexMetadata.builder("index").settings(built).build();
        IndexSettings indexSettings = new IndexSettings(meta, built);
        MapperRegistry mapperRegistry = new IndicesModule(List.of()).getMapperRegistry();
        SimilarityService similarityService = new SimilarityService(indexSettings, null, Map.of());
        BitsetFilterCache bitsetFilterCache = new BitsetFilterCache(indexSettings, BitsetFilterCache.Listener.NOOP);
        MapperService mapperService = new MapperService(
            () -> TransportVersion.current(),
            f -> true,
            indexSettings,
            IndexAnalyzers.of(
                Map.of("default", new NamedAnalyzer("default", AnalyzerScope.INDEX, new StandardAnalyzer())),
                Map.of("lowercase", new NamedAnalyzer("lowercase", AnalyzerScope.INDEX, new LowercaseNormalizer()))
            ),
            parserConfig(),
            similarityService,
            mapperRegistry,
            () -> {
                throw new UnsupportedOperationException();
            },
            () -> true,
            new ScriptCompiler() {
                @Override
                public <T> T compile(Script script, ScriptContext<T> scriptContext) {
                    throw new UnsupportedOperationException();
                }
            },
            bitsetFilterCache::getBitSetProducer,
            MapperMetrics.NOOP,
            null,
            null
        );
        String mapping = """
            {"_doc": {%s"properties": {"@timestamp": {"type": "date"}, "status": {"type": "long"}, \
            "host": {"properties": {"name": {"type": "keyword"}}}}}}""".formatted(
            dataStream ? "\"_data_stream_timestamp\": {\"enabled\": true}, " : ""
        );
        try {
            mapperService.merge("_doc", new CompressedXContent(mapping), MapperService.MergeReason.MAPPING_UPDATE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return mapperService;
    }

    private static XContentParserConfiguration parserConfig() {
        return XContentParserConfiguration.EMPTY.withRegistry(new NamedXContentRegistry(ClusterModule.getNamedXWriteables()))
            .withDeprecationHandler(LoggingDeprecationHandler.INSTANCE);
    }

    private static SearchExecutionContext searchExecutionContext(MapperService mapperService, IndexSearcher searcher) {
        return new SearchExecutionContext(
            0,
            0,
            mapperService.getIndexSettings(),
            null,
            (ft, fdc) -> ft.fielddataBuilder(fdc).build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService()),
            mapperService,
            mapperService.mappingLookup(),
            new SimilarityService(mapperService.getIndexSettings(), null, Map.of()),
            null,
            parserConfig(),
            new NamedWriteableRegistry(ClusterModule.getNamedWriteables()),
            null,
            searcher,
            () -> 1L,
            null,
            null,
            () -> true,
            null,
            Collections.emptyMap(),
            null,
            MapperMetrics.NOOP,
            new ShardSearchStats(new SearchStatsSettings(new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)))
        );
    }

    /**
     * The timestamp of the {@code i}-th document: one day, evenly spread.
     */
    private static long timestamp(int i, int docs) {
        return START + i * (DAY / docs);
    }

    /**
     * A few values, one of which covers most of the documents, fixed per document.
     */
    private static long status(int i) {
        int h = Math.floorMod(Long.hashCode(i * 0xC2B2AE3D27D4EB4FL), 100);
        return h < 90 ? 200 : h < 95 ? 404 : h < 98 ? 500 : 301;
    }

    private String sortFieldName() {
        return sortField.equals("status") ? STATUS : TIMESTAMP;
    }

    private static String host(int i) {
        // Fixed per document so every index of the same size holds the same data
        return String.format(Locale.ROOT, "host-%03d", Math.floorMod(Long.hashCode(i * 0x9E3779B97F4A7C15L), HOSTS));
    }

    private static final List<String> QUERY_HOSTS = List.of("host-001", "host-123", "host-456", "host-789", "host-999");

    private static QueryBuilder queryBuilder(String query) {
        return switch (query) {
            case "match_all" -> new MatchAllQueryBuilder();
            case "range" -> new RangeQueryBuilder(TIMESTAMP).gte(START + DAY / 4).lt(START + 3 * DAY / 4).format("epoch_millis");
            case "terms" -> new TermsQueryBuilder(HOST, QUERY_HOSTS);
            default -> throw new IllegalArgumentException("unknown query [" + query + "]");
        };
    }

    /**
     * Whether the {@code i}-th document matches {@code query}.
     */
    private static boolean matches(String query, int i, int docs) {
        return switch (query) {
            case "match_all" -> true;
            case "range" -> {
                long t = timestamp(i, docs);
                yield t >= START + DAY / 4 && t < START + 3 * DAY / 4;
            }
            case "terms" -> QUERY_HOSTS.contains(host(i));
            default -> throw new IllegalArgumentException("unknown query [" + query + "]");
        };
    }

    private static void writeIndex(Directory dir, MapperService mapperService, int docs, int segments, boolean shuffled)
        throws IOException {
        IndexSettings indexSettings = mapperService.getIndexSettings();
        IndexWriterConfig config = new IndexWriterConfig();
        config.setMergePolicy(NoMergePolicy.INSTANCE);
        // Segments are cut by the commits below only
        config.setRAMBufferSizeMB(1024);
        CodecService codecService = new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        config.setCodec(codecService.codec(EngineConfig.INDEX_CODEC_SETTING.get(indexSettings.getSettings())));
        var sort = indexSettings.getIndexSortConfig()
            .buildIndexSort(
                mapperService::fieldType,
                (ft, searchLookup) -> ft.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "index sort"))
                    .build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService())
            );
        if (sort != null) {
            config.setIndexSort(sort);
        }
        int[] order = new int[docs];
        for (int i = 0; i < docs; i++) {
            order[i] = i;
        }
        if (shuffled) {
            Random random = new Random(42);
            for (int i = docs - 1; i > 0; i--) {
                int j = random.nextInt(i + 1);
                int tmp = order[i];
                order[i] = order[j];
                order[j] = tmp;
            }
        }
        int perSegment = Math.ceilDiv(docs, segments);
        try (IndexWriter writer = new IndexWriter(dir, config)) {
            for (int n = 0; n < docs; n++) {
                int i = order[n];
                String source = String.format(
                    Locale.ROOT,
                    "{\"@timestamp\": %d, \"status\": %d, \"host\": {\"name\": \"%s\"}}",
                    timestamp(i, docs),
                    status(i),
                    host(i)
                );
                ParsedDocument parsed = mapperService.documentMapper()
                    .parse(
                        new SourceToParse(Integer.toString(i), new BytesArray(source.getBytes(StandardCharsets.UTF_8)), XContentType.JSON)
                    );
                List<LuceneDocument> luceneDocs = parsed.docs();
                writer.addDocuments(luceneDocs);
                if ((n + 1) % perSegment == 0) {
                    writer.commit();
                }
            }
            writer.commit();
        }
    }

    /**
     * Checks every combination of the parameters on a small index against the expected first sort values.
     */
    static void selfTest() {
        for (String mode : List.of("standard", "logsdb", "logsdb_columnar")) {
            for (String indexSort : List.of("host", "timestamp", "bucket", "none")) {
                if (indexSort.equals("none") && mode.equals("standard") == false) {
                    continue;
                }
                for (String timestamps : List.of("append", "shuffled")) {
                    for (int segments : new int[] { 1, 10 }) {
                        for (String order : List.of("desc", "asc")) {
                            for (String query : List.of("match_all", "range", "terms")) {
                                for (int limit : new int[] { 1, 100, 10_000 }) {
                                    for (int drivers : new int[] { 1, 4 }) {
                                        for (String dataStream : List.of("false", "true")) {
                                            LuceneTopNSourceBenchmark bench = new LuceneTopNSourceBenchmark();
                                            bench.mode = mode;
                                            bench.indexSort = indexSort;
                                            bench.timestamps = timestamps;
                                            bench.segments = segments;
                                            bench.docs = 20_000;
                                            bench.order = order;
                                            bench.query = query;
                                            bench.limit = limit;
                                            bench.drivers = drivers;
                                            bench.dataStream = dataStream;
                                            bench.sortField = "timestamp";
                                            bench.check();
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * The sort on a few values, over the same parameters that matter for it.
     */
    static void selfTestStatus() {
        for (String mode : List.of("standard", "logsdb", "logsdb_columnar")) {
            for (int segments : new int[] { 1, 10 }) {
                for (String order : List.of("desc", "asc")) {
                    for (String query : List.of("match_all", "terms")) {
                        for (int limit : new int[] { 1, 100, 10_000 }) {
                            for (int drivers : new int[] { 1, 4 }) {
                                LuceneTopNSourceBenchmark bench = new LuceneTopNSourceBenchmark();
                                bench.mode = mode;
                                bench.indexSort = "timestamp";
                                bench.timestamps = "append";
                                bench.segments = segments;
                                bench.docs = 20_000;
                                bench.order = order;
                                bench.query = query;
                                bench.limit = limit;
                                bench.drivers = drivers;
                                bench.dataStream = "false";
                                bench.sortField = "status";
                                bench.check();
                            }
                        }
                    }
                }
            }
        }
    }

    private void check() {
        try {
            setup();
            try {
                checkIndexSort();
                long[] actual = sortValues(collect());
                long[] expected = expected();
                if (Arrays.equals(actual, expected) == false) {
                    throw new AssertionError(
                        "["
                            + indexKey()
                            + " "
                            + order
                            + " "
                            + query
                            + " limit "
                            + limit
                            + " drivers "
                            + drivers
                            + "] expected "
                            + summary(expected)
                            + " but got "
                            + summary(actual)
                    );
                }
            } finally {
                tearDown();
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void checkIndexSort() {
        String expected = switch (indexSort) {
            case "none" -> null;
            case "timestamp" -> TIMESTAMP;
            case "bucket" -> "DATE_TRUNC(1 hour, @timestamp)";
            case "host" -> HOST;
            default -> throw new IllegalArgumentException("unknown index sort [" + indexSort + "]");
        };
        for (LeafReaderContext leaf : reader.leaves()) {
            Sort sort = leaf.reader().getMetaData().sort();
            String first = sort == null ? null : sort.getSort()[0].getField();
            if (Objects.equals(first, expected) == false) {
                throw new AssertionError("[" + indexKey() + "] expected the index sort to start with [" + expected + "] but got " + sort);
            }
        }
    }

    private static String summary(long[] values) {
        return values.length + " values " + Arrays.toString(Arrays.copyOf(values, Math.min(values.length, 5)));
    }

    /**
     * The first sort values of the top N over the pages of all drivers, in sort order.
     */
    private long[] sortValues(List<Page> pages) throws IOException {
        List<LeafReaderContext> leaves = reader.leaves();
        List<Long> values = new ArrayList<>();
        for (Page page : pages) {
            DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
            for (int p = 0; p < page.getPositionCount(); p++) {
                LeafReaderContext leaf = leaves.get(docs.segments().getInt(p));
                SortedNumericDocValues dv = DocValues.getSortedNumeric(leaf.reader(), sortFieldName());
                if (dv.advanceExact(docs.docs().getInt(p)) == false) {
                    throw new AssertionError("document without a timestamp");
                }
                values.add(dv.nextValue());
            }
            page.releaseBlocks();
        }
        return topN(values.stream().mapToLong(Long::longValue).toArray());
    }

    private long[] expected() {
        long[] values = new long[docs];
        int n = 0;
        for (int i = 0; i < docs; i++) {
            if (matches(query, i, docs)) {
                values[n++] = sortField.equals("status") ? status(i) : timestamp(i, docs);
            }
        }
        return topN(Arrays.copyOf(values, n));
    }

    private long[] topN(long[] values) {
        Arrays.sort(values);
        if (order.equals("desc")) {
            for (int i = 0, j = values.length - 1; i < j; i++, j--) {
                long tmp = values[i];
                values[i] = values[j];
                values[j] = tmp;
            }
        }
        return Arrays.copyOf(values, Math.min(limit, values.length));
    }
}
