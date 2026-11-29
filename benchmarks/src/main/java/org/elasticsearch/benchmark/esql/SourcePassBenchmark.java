/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.esql;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.lucene.pass.AndStage;
import org.elasticsearch.compute.lucene.pass.CarryingPass;
import org.elasticsearch.compute.lucene.pass.DocColumns;
import org.elasticsearch.compute.lucene.pass.ExpressionStage;
import org.elasticsearch.compute.lucene.pass.NativeStage;
import org.elasticsearch.compute.lucene.pass.PassStage;
import org.elasticsearch.compute.lucene.pass.SharedDocColumns;
import org.elasticsearch.compute.lucene.pass.SourcePassQuery;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneCountOperator;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.Warnings;
import org.elasticsearch.index.search.stats.SearchStatsSettings;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;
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

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A filter the source evaluates on each batch of docs, against the separate filter step a plan has today. Every variant reads the same four-segment index and emits
 * the docs that pass; each variant's count is checked against the others before JMH runs, so a faster variant that answers
 * differently fails in {@link #setup()}.
 * <p>
 * The native predicate is a term query on {@code tag}; {@code hits} picks how its matches are laid out: {@code dense50}
 * (half the docs at random), {@code sparse1} (1% at random), {@code rare001} (0.01% at random) and {@code clustered1} (1%
 * in runs of 10k contiguous docs, where Lucene's skipping has the most to give). The residual expression is
 * {@code price * qty > 400} over two doc-value columns.
 * <ul>
 *   <li>{@code luceneOnly}: a source operator over the term query, no expression. The floor for the rest.</li>
 *   <li>{@code treeNativeOnly}: the same query as the only leaf of a source pass tree. Against {@code luceneOnly} it is the
 *       price of walking in windows instead of the term query's own bulk scorer, so it shows whether the windows lose
 *       skipping.</li>
 *   <li>{@code afterSource}: the term query, then the two columns loaded for every doc it matches, then the same evaluator a tree
 *       node uses, as a field extraction followed by a filter does.</li>
 *   <li>{@code inSource}: the term query and the expression in one tree; the columns are loaded for the docs the term query
 *       matches, in windows.</li>
 *   <li>{@code afterSourceWithOutput}, {@code inSourceWithOutput} (nodes share loaded columns) and {@code inSourceWithOutputUnshared}: the expression is {@code price > 10 AND price * qty > 400}
 *       and the query outputs both columns. The separate filter step loads each column once. The tree has a node for each
 *       conjunct, each loading what it reads, and the output loads again for the docs that pass; see the {@code LOADS}
 *       lines printed by {@link #setup()} for how many values each variant loads.</li>
 * </ul>
 * The columns are read from doc values by one loader shared by every variant, so the numbers show the cost of the shape of
 * the plan, not of the block loaders. A result is the time to drain the operator over the whole index.
 */
@Fork(1)
@Warmup(iterations = 4, time = 2)
@Measurement(iterations = 6, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Thread)
public class SourcePassBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int INDEX_DOCS = 2_000_000;
    private static final int SEGMENT_DOCS = 500_000;
    private static final int MAX_PAGE_SIZE = 8192;
    private static final long PRODUCT_THRESHOLD = 400;
    private static final long PRICE_THRESHOLD = 10;
    private static final String TAG = "tag";
    private static final String HIT = "hit";
    private static final String MISS = "miss";

    private static final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();
    private static final DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);

    @Param({ "dense50", "sparse1", "rare001", "clustered1" })
    public String hits;

    @Param({ "1024", "4096" })
    public int windowSize;

    private Directory directory;
    private DirectoryReader reader;
    private IndexSearcher searcher;
    private Query term;
    private Weight termWeight;
    private ShardContext shard;
    private final AtomicLong valuesLoaded = new AtomicLong();

    @Setup(Level.Trial)
    public void setup() throws IOException {
        Random random = new Random(42L);
        directory = new ByteBuffersDirectory();
        try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
            for (int i = 0; i < INDEX_DOCS; i++) {
                Document doc = new Document();
                doc.add(new StringField(TAG, isHit(i, random) ? HIT : MISS, Field.Store.NO));
                doc.add(new NumericDocValuesField("price", 1 + random.nextInt(40)));
                doc.add(new NumericDocValuesField("qty", 1 + random.nextInt(40)));
                writer.addDocument(doc);
                if ((i + 1) % SEGMENT_DOCS == 0) {
                    writer.commit();
                }
            }
            writer.commit();
        }
        reader = DirectoryReader.open(directory);
        searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);
        term = searcher.rewrite(new TermQuery(new Term(TAG, HIT)));
        termWeight = NativeStage.weight(searcher, term);
        shard = new BenchmarkShardContext();

        long native_ = luceneOnly();
        long nativeTree = treeNativeOnly();
        long two = afterSource();
        long counted = countInSource();
        if (counted != two) {
            throw new AssertionError("count: separate filter emitted [" + two + "], count source counted [" + counted + "]");
        }
        long one = inSource();
        if (native_ != nativeTree) {
            throw new AssertionError("native only: operator emitted [" + native_ + "], tree emitted [" + nativeTree + "]");
        }
        if (two != one) {
            throw new AssertionError("expression: separate filter emitted [" + two + "], in-source filter emitted [" + one + "]");
        }
        valuesLoaded.set(0);
        long twoOut = afterSourceWithOutput();
        long twoLoads = valuesLoaded.getAndSet(0);
        long oneOut = inSourceWithOutputUnshared();
        long oneLoads = valuesLoaded.getAndSet(0);
        long sharedOut = inSourceWithOutput();
        long sharedLoads = valuesLoaded.getAndSet(0);
        long carriedOut = inSourceCarried();
        long carriedLoads = valuesLoaded.getAndSet(0);
        if (carriedOut != oneOut) {
            throw new AssertionError("with output: carried columns emitted [" + carriedOut + "], unshared [" + oneOut + "]");
        }
        if (sharedOut != oneOut) {
            throw new AssertionError("with output: shared columns emitted [" + sharedOut + "], unshared [" + oneOut + "]");
        }
        if (twoOut != oneOut) {
            throw new AssertionError("with output: separate filter emitted [" + twoOut + "], in-source filter emitted [" + oneOut + "]");
        }
        System.out.printf(
            "LOADS hits=%s matches=%d passing=%d withOutput=%d afterSourceValuesLoaded=%d inSourceUnsharedValuesLoaded=%d inSourceSharedValuesLoaded=%d inSourceCarriedValuesLoaded=%d%n",
            hits,
            native_,
            two,
            twoOut,
            twoLoads,
            oneLoads,
            sharedLoads,
            carriedLoads
        );
    }

    private boolean isHit(int doc, Random random) {
        return switch (hits) {
            case "dense50" -> random.nextInt(2) == 0;
            case "sparse1" -> random.nextInt(100) == 0;
            case "rare001" -> random.nextInt(10_000) == 0;
            case "clustered1" -> (doc / 10_000) % 100 == 0;
            default -> throw new IllegalArgumentException("unknown hits: " + hits);
        };
    }

    @Benchmark
    public long luceneOnly() throws IOException {
        return drain(operator(term), null);
    }

    @Benchmark
    public long treeNativeOnly() throws IOException {
        return drain(operator(new SourcePassQuery(() -> NativeStage.of(termWeight), windowSize, "native")), null);
    }

    @Benchmark
    public long afterSource() throws IOException {
        DocColumns columns = columns();
        ExpressionEvaluator evaluator = new ProductAbove(PRODUCT_THRESHOLD);
        return drain(operator(term), page -> {
            try {
                return passing(page, columns, evaluator);
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
    }

    @Benchmark
    public long inSource() throws IOException {
        DocColumns columns = columns();
        SourcePassQuery query = new SourcePassQuery(
            () -> new AndStage(
                NativeStage.of(termWeight),
                new ExpressionStage(new ProductAbove(PRODUCT_THRESHOLD), List.of("price", "qty"), columns)
            ),
            windowSize,
            "filter in source"
        );
        return drain(operator(query), null);
    }

    @Benchmark
    public long afterSourceWithOutput() throws IOException {
        DocColumns columns = columns();
        ExpressionEvaluator evaluator = new PriceAndProductAbove(PRICE_THRESHOLD, PRODUCT_THRESHOLD);
        return drain(operator(term), page -> {
            try {
                return passing(page, columns, evaluator);
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
    }

    /** The two nodes read their fields through {@link SharedDocColumns}, so a field a window already loaded is not loaded again. */
    @Benchmark
    public long inSourceWithOutput() throws IOException {
        return inSourceWithOutput(new SharedDocColumns(columns()));
    }

    /**
     * The same two nodes, but the tree carries {@code price} and {@code qty}: the source page holds the columns the nodes loaded
     * for the docs that passed, so the output loads nothing.
     */
    @Benchmark
    public long inSourceCarried() throws IOException {
        SourcePassQuery query = new SourcePassQuery(driver -> {
            SharedDocColumns shared = new SharedDocColumns(columns());
            PassStage root = new AndStage(
                NativeStage.of(termWeight),
                new ExpressionStage(new PriceAbove(PRICE_THRESHOLD), List.of("price"), shared),
                new ExpressionStage(new ProductAbove(PRODUCT_THRESHOLD), List.of("price", "qty"), shared)
            );
            return new CarryingPass(root, shared, List.of("price", "qty"), List.of(ElementType.LONG, ElementType.LONG));
        }, windowSize, "filter in source, carried");
        return drain(operator(query), page -> {
            if (page.getBlockCount() != 3 || page.getBlock(1).getPositionCount() != page.getPositionCount()) {
                throw new AssertionError("a page must carry both columns");
            }
            return page.getPositionCount();
        });
    }

    /** The same tree, counted by the count source: each window adds up the docs it accepted and no page of doc ids is built. */
    @Benchmark
    public long countInSource() throws IOException {
        SourcePassQuery query = new SourcePassQuery(
            driver -> new AndStage(
                NativeStage.of(termWeight),
                new ExpressionStage(new ProductAbove(PRODUCT_THRESHOLD), List.of("price", "qty"), columns())
            ),
            windowSize,
            "count in source"
        );
        SourceOperator operator = new LuceneCountOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ctx -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            DataPartitioning.SHARD,
            0,
            1,
            List.of(),
            LuceneOperator.NO_LIMIT,
            () -> 0L,
            1,
            QueryWarnings.NOOP
        ).get(driverContext);
        return drain(operator, page -> {
            LongBlock counts = page.getBlock(0);
            long total = 0;
            for (int position = 0; position < counts.getPositionCount(); position++) {
                total += counts.getLong(counts.getFirstValueIndex(position));
            }
            return total;
        }, true);
    }

    @Benchmark
    public long inSourceWithOutputUnshared() throws IOException {
        return inSourceWithOutput(columns());
    }

    private long inSourceWithOutput(DocColumns columns) throws IOException {
        SourcePassQuery query = new SourcePassQuery(
            () -> new AndStage(
                NativeStage.of(termWeight),
                new ExpressionStage(new PriceAbove(PRICE_THRESHOLD), List.of("price"), columns),
                new ExpressionStage(new ProductAbove(PRODUCT_THRESHOLD), List.of("price", "qty"), columns)
            ),
            windowSize,
            "filter in source, two nodes"
        );
        return drain(operator(query), page -> {
            try {
                loadOutput(page, columns);
            } catch (IOException e) {
                throw new AssertionError(e);
            }
            return page.getPositionCount();
        });
    }

    private interface PageCount {
        long count(Page page);
    }

    private long drain(SourceOperator operator, PageCount perPage) {
        return drain(operator, perPage, false);
    }

    private long drain(SourceOperator operator, PageCount perPage, boolean ignored) {
        long emitted = 0;
        try {
            while (operator.isFinished() == false) {
                Page page = operator.getOutput();
                if (page != null) {
                    emitted += perPage == null ? page.getPositionCount() : perPage.count(page);
                    page.releaseBlocks();
                }
            }
        } finally {
            operator.close();
        }
        return emitted;
    }

    private SourceOperator operator(Query query) {
        return new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ctx -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            DataPartitioning.SHARD,
            DataPartitioning.AutoStrategy.DEFAULT,
            0,
            1,
            MAX_PAGE_SIZE,
            LuceneOperator.NO_LIMIT,
            false,
            () -> 0L,
            1,
            QueryWarnings.NOOP
        ).get(driverContext);
    }

    /**
     * What a field extraction followed by a filter does with a page of docs: loads the columns for every doc, evaluates them
     * with the same evaluator a tree node uses, and counts the rows that pass.
     */
    private long passing(Page page, DocColumns columns, ExpressionEvaluator evaluator) throws IOException {
        DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
        LeafReaderContext leaf = reader.leaves().get(docs.segments().getInt(0));
        int[] ids = new int[docs.getPositionCount()];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = docs.docs().getInt(i);
        }
        long passing = 0;
        Block price = columns.load("price", leaf, ids);
        Block qty = columns.load("qty", leaf, ids);
        try (Page loaded = new Page(ids.length, price, qty); BooleanBlock result = (BooleanBlock) evaluator.eval(loaded)) {
            for (int i = 0; i < ids.length; i++) {
                if (result.getBoolean(result.getFirstValueIndex(i))) {
                    passing++;
                }
            }
        }
        return passing;
    }

    private void loadOutput(Page page, DocColumns columns) throws IOException {
        DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
        LeafReaderContext leaf = reader.leaves().get(docs.segments().getInt(0));
        int[] ids = new int[docs.getPositionCount()];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = docs.docs().getInt(i);
        }
        try (Block price = columns.load("price", leaf, ids); Block qty = columns.load("qty", leaf, ids)) {
            if (price.getPositionCount() != ids.length || qty.getPositionCount() != ids.length) {
                throw new AssertionError("short column");
            }
        }
    }

    private DocColumns columns() {
        return (field, leaf, docs) -> {
            valuesLoaded.addAndGet(docs.length);
            NumericDocValues values = leaf.reader().getNumericDocValues(field);
            try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(docs.length)) {
                for (int doc : docs) {
                    if (values != null && values.advanceExact(doc)) {
                        builder.appendLong(values.longValue());
                    } else {
                        builder.appendNull();
                    }
                }
                return builder.build();
            }
        };
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        reader.close();
        directory.close();
    }

    /** {@code price * qty > threshold}. */
    private static final class ProductAbove implements ExpressionEvaluator {
        private final long threshold;

        private ProductAbove(long threshold) {
            this.threshold = threshold;
        }

        @Override
        public Block eval(Page page) {
            LongBlock price = page.getBlock(0);
            LongBlock qty = page.getBlock(1);
            try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(page.getPositionCount())) {
                for (int i = 0; i < page.getPositionCount(); i++) {
                    builder.appendBoolean(price.getLong(price.getFirstValueIndex(i)) * qty.getLong(qty.getFirstValueIndex(i)) > threshold);
                }
                return builder.build();
            }
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }

    /** {@code price > priceThreshold AND price * qty > productThreshold}. */
    private static final class PriceAndProductAbove implements ExpressionEvaluator {
        private final long priceThreshold;
        private final long productThreshold;

        private PriceAndProductAbove(long priceThreshold, long productThreshold) {
            this.priceThreshold = priceThreshold;
            this.productThreshold = productThreshold;
        }

        @Override
        public Block eval(Page page) {
            LongBlock price = page.getBlock(0);
            LongBlock qty = page.getBlock(1);
            try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(page.getPositionCount())) {
                for (int i = 0; i < page.getPositionCount(); i++) {
                    long p = price.getLong(price.getFirstValueIndex(i));
                    builder.appendBoolean(p > priceThreshold && p * qty.getLong(qty.getFirstValueIndex(i)) > productThreshold);
                }
                return builder.build();
            }
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }

    /** {@code price > threshold}. */
    private static final class PriceAbove implements ExpressionEvaluator {
        private final long threshold;

        private PriceAbove(long threshold) {
            this.threshold = threshold;
        }

        @Override
        public Block eval(Page page) {
            LongBlock price = page.getBlock(0);
            try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(page.getPositionCount())) {
                for (int i = 0; i < page.getPositionCount(); i++) {
                    builder.appendBoolean(price.getLong(price.getFirstValueIndex(i)) > threshold);
                }
                return builder.build();
            }
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }

    private final class BenchmarkShardContext implements ShardContext {
        private final ShardSearchStats stats = new ShardSearchStats(
            new SearchStatsSettings(new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))
        );

        @Override
        public int index() {
            return 0;
        }

        @Override
        public IndexSearcher searcher() {
            return searcher;
        }

        @Override
        public String shardIdentifier() {
            return "bench";
        }

        @Override
        public ShardSearchStats stats() {
            return stats;
        }

        @Override
        public Optional<SortAndFormats> buildSort(List<SortBuilder<?>> sorts) {
            throw new UnsupportedOperationException();
        }

        @Override
        public SourceLoader newSourceLoader(Set<String> sourcePaths) {
            throw new UnsupportedOperationException();
        }

        @Override
        public BlockLoader blockLoader(
            String name,
            boolean asUnsupportedSource,
            MappedFieldType.FieldExtractPreference fieldExtractPreference,
            BlockLoaderFunctionConfig blockLoaderFunctionConfig,
            Warnings warnings,
            ByteSizeValue blockLoaderSizeOrdinals,
            ByteSizeValue blockLoaderSizeScript
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public MappedFieldType fieldType(String name) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void incRef() {}

        @Override
        public boolean tryIncRef() {
            return true;
        }

        @Override
        public boolean decRef() {
            return false;
        }

        @Override
        public boolean hasReferences() {
            return true;
        }
    }
}
