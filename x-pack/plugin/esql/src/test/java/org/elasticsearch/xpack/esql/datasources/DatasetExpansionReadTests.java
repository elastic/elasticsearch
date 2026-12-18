/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromList;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.grok.MatcherWatchdog;
import org.elasticsearch.node.Node;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandDatasetTests;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionContractTestCase.Element;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionContractTestCase.Row;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.OutputExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.ExplainPlanTransformer;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.junit.Before;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_SEARCH_STATS;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;

/**
 * Follows a dataset's {@code NESTED_EXPAND} from the query to the reader. The query runs over {@code ds} of
 * {@link AnalyzerNestedExpandDatasetTests}. The coordinator optimizes it, then a node runs the whole local optimizer, whose
 * last rule moves the expansion into the scan. {@link LocalExecutionPlanner} and the file source factory then build the read,
 * over a reader that expands rows held in memory.
 */
public class DatasetExpansionReadTests extends ESTestCase {

    private static final BlockFactory BLOCK_FACTORY = TestBlockFactory.getNonBreakingInstance();

    private static final List<Row> ROWS = List.of(
        new Row(1, "a", Arrays.asList(new Element(10L, "x"), new Element(20L, "y"))),
        new Row(2, "b", null),
        new Row(3, "c", Arrays.asList(new Element(30L, "z")))
    );

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    /**
     * The reader gets the column to expand with exactly the fields the query reads. The operator's context carries it beside
     * the scan's columns, in the scan's order. The read gives one row per element, and one row of nulls for the file row whose
     * list is missing.
     */
    public void testTheScanThatExpandsReachesTheReader() throws IOException {
        List<List<DatasetField>> expansions = new ArrayList<>();
        FormatReaderRegistry formats = formats(expansions);

        PhysicalPlan plan = nodePlan("FROM ds | NESTED_EXPAND items | KEEP items.qty, items.sku | LIMIT 10", formats);
        ExternalSourceExec scan = plan.collect(ExternalSourceExec.class).getFirst();
        assertThat(names(scan.output()), containsInAnyOrder("items.qty", "items.sku"));
        assertThat(scan.expandedColumns(), hasSize(1));
        DatasetField expanded = scan.expandedColumns().getFirst();
        assertEquals("items", expanded.name());
        assertThat(expanded.element().children().keySet(), containsInAnyOrder("qty", "sku"));

        AtomicReference<SourceOperatorContext> context = new AtomicReference<>();
        AtomicReference<SourceOperator.SourceOperatorFactory> operators = new AtomicReference<>();
        OperatorFactoryRegistry registry = new OperatorFactoryRegistry(
            Map.of("parquet", fileSourceFactory(formats)),
            Map.of(),
            Runnable::run
        ) {
            @Override
            public SourceOperator.SourceOperatorFactory factory(SourceOperatorContext sourceContext) {
                context.set(sourceContext);
                operators.set(super.factory(sourceContext));
                return operators.get();
            }
        };
        planner(registry).plan("test", FoldContext.small(), PlannerSettings.DEFAULTS, plan, EmptyIndexedByShardId.instance(), false);

        assertEquals(List.of(expanded), context.get().expandedColumns());
        assertEquals(names(scan.output()), context.get().projectedColumns());
        assertThat(expansions, contains(List.of(expanded)));

        List<List<Object>> expected = new ArrayList<>();
        for (Row row : ROWS) {
            for (Element element : row.items() == null ? Arrays.asList((Element) null) : row.items()) {
                List<Object> values = new ArrayList<>();
                for (Attribute column : scan.output()) {
                    values.add(element == null ? null : column.name().equals("items.qty") ? element.qty() : element.sku());
                }
                expected.add(values);
            }
        }
        assertEquals(expected, drive(operators.get()));
    }

    /**
     * The query keeps {@code items.tags}, a list inside the element, which the reader cannot read. The scan does not ask the
     * reader for it, and the whole plan, run to the end, gives it as null on every element row.
     */
    public void testAnElementColumnTheReaderCannotReadIsNullOnEveryElementRow() throws Exception {
        List<List<DatasetField>> expansions = new ArrayList<>();
        FormatReaderRegistry formats = formats(expansions);
        PhysicalPlan plan = nodePlan("FROM ds | NESTED_EXPAND items | KEEP items.qty, items.tags | LIMIT 10", formats);
        ExternalSourceExec scan = plan.collect(ExternalSourceExec.class).getFirst();
        assertThat(names(scan.output()), contains("items.qty"));
        assertThat(scan.expandedColumns().getFirst().element().children().keySet(), contains("qty"));

        AtomicReference<SourceOperatorContext> context = new AtomicReference<>();
        OperatorFactoryRegistry registry = new OperatorFactoryRegistry(
            Map.of("parquet", fileSourceFactory(formats)),
            Map.of(),
            Runnable::run
        ) {
            @Override
            public SourceOperator.SourceOperatorFactory factory(SourceOperatorContext sourceContext) {
                context.set(sourceContext);
                return super.factory(sourceContext);
            }
        };
        List<List<Object>> rows = new ArrayList<>();
        OutputExec output = new OutputExec(plan, page -> {
            try {
                rows.addAll(rows(page));
            } finally {
                page.releaseBlocks();
            }
        });
        TestThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            List<Driver> drivers = planner(registry).plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                output,
                EmptyIndexedByShardId.instance(),
                false
            ).createDrivers("test");
            for (Driver driver : drivers) {
                PlainActionFuture<Void> done = new PlainActionFuture<>();
                Driver.start(
                    threadPool.getThreadContext(),
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    driver,
                    Driver.DEFAULT_MAX_ITERATIONS,
                    done
                );
                done.get(10, TimeUnit.SECONDS);
            }
        } finally {
            terminate(threadPool);
        }

        assertEquals(List.of("items.qty"), context.get().projectedColumns());
        assertEquals(List.of("items.qty", "items.tags"), names(plan.output()));
        assertEquals(List.of(row(10L, null), row(20L, null), row(null, null), row(30L, null)), rows);
    }

    /**
     * EXPLAIN replaces each source with an empty one that has the same columns. So the scan and its column to expand are
     * gone, and nothing asks for a reader.
     */
    public void testExplainReadsNothing() throws IOException {
        List<List<DatasetField>> expansions = new ArrayList<>();
        PhysicalPlan plan = nodePlan("FROM ds | NESTED_EXPAND items | KEEP items.qty, items.sku | LIMIT 10", formats(expansions));
        ExternalSourceExec scan = plan.collect(ExternalSourceExec.class).getFirst();
        assertThat(scan.expandedColumns(), hasSize(1));

        PhysicalPlan explained = ExplainPlanTransformer.replaceDataSourcesWithEmpty(plan);
        assertThat(explained.collect(ExternalSourceExec.class), empty());
        assertEquals(scan.output(), explained.collect(LocalSourceExec.class).getFirst().output());
        OperatorFactoryRegistry refusing = new OperatorFactoryRegistry(Map.of(), Map.of(), Runnable::run) {
            @Override
            public SourceOperator.SourceOperatorFactory factory(SourceOperatorContext sourceContext) {
                throw new AssertionError("EXPLAIN asked for a reader");
            }
        };
        planner(refusing).plan("test", FoldContext.small(), PlannerSettings.DEFAULTS, explained, EmptyIndexedByShardId.instance(), false);
        assertThat(expansions, empty());
    }

    /** Registers the in-memory reader as the dataset's format. Each call to expand is recorded in {@code expansions}. */
    private static FormatReaderRegistry formats(List<List<DatasetField>> expansions) {
        FormatReaderRegistry formats = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formats.registerLazy(
            "parquet",
            (s, bf) -> new RecordingReader(new InMemoryExpandingFormatReader(BLOCK_FACTORY), expansions),
            null,
            null
        );
        formats.registerExtension(".parquet", "parquet");
        return formats;
    }

    /** What a node makes of the coordinator's optimized plan, given as one fragment, with {@link PlannerUtils#localPlan}. */
    private static PhysicalPlan nodePlan(String query, FormatReaderRegistry formats) {
        TransportVersion version = TransportVersion.current();
        assertTrue(version.supports(DatasetNestedExpand.VERSION));
        LogicalPlan analyzed = AnalyzerNestedExpandDatasetTests.analyze(query, version);
        // The coordinator optimizes and then refuses every expansion for now. This runs the optimization without that check
        LogicalPlan optimized = new LogicalPlanOptimizer(logicalOptimizerContext(TEST_CFG, FoldContext.small(), version)) {
            LogicalPlan withoutVerification() {
                return execute(analyzed);
            }
        }.withoutVerification();
        return PlannerUtils.localPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            TEST_CFG,
            FoldContext.small(),
            new FragmentExec(optimized),
            TEST_SEARCH_STATS,
            formats,
            List.of(),
            null
        );
    }

    private static FileSourceFactory fileSourceFactory(FormatReaderRegistry formats) {
        StorageProviderRegistry storages = new StorageProviderRegistry(Settings.EMPTY);
        storages.registerFactory("s3", StorageProviderFactory.noConfigKeys(RowsProvider::new));
        return new FileSourceFactory(
            storages,
            formats,
            new DecompressionCodecRegistry(),
            Settings.EMPTY,
            null,
            null,
            null,
            null,
            AdmissionTracker.NOOP,
            () -> false
        );
    }

    private static LocalExecutionPlanner planner(OperatorFactoryRegistry registry) {
        return new LocalExecutionPlanner(
            "test",
            "",
            null,
            BigArrays.NON_RECYCLING_INSTANCE,
            BLOCK_FACTORY,
            Settings.builder()
                .put(ClusterName.CLUSTER_NAME_SETTING.getKey(), "dev-cluster")
                .put(Node.NODE_NAME_SETTING.getKey(), "node-1")
                .put(Federation.FEDERATION_ENABLED.getKey(), true)
                .build(),
            TEST_CFG,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            ProjectMetadata.builder(randomProjectIdOrDefault()).build(),
            // No shard: the plan reads only the dataset
            new EsPhysicalOperationProviders(
                FoldContext.small(),
                TEST_CFG,
                new IndexedByShardIdFromList<>(List.of()),
                null,
                PlannerSettings.DEFAULTS,
                () -> 0L,
                QueryWarnings.EMIT
            ),
            registry,
            null,
            null,
            0,
            MatcherWatchdog.noop(),
            TransportVersion.current(),
            null,
            LocalExecutionPlanner.ExternalComputeContext.NONE,
            null,
            () -> false,
            null
        );
    }

    /** Runs one operator from the factory to the end and returns its rows. */
    private static List<List<Object>> drive(SourceOperator.SourceOperatorFactory factory) {
        List<List<Object>> rows = new ArrayList<>();
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, BLOCK_FACTORY, null);
        try (SourceOperator operator = factory.get(driverContext)) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (operator.isFinished() == false && System.nanoTime() < deadline) {
                Page page = operator.getOutput();
                if (page == null) {
                    continue;
                }
                try {
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        List<Object> row = new ArrayList<>();
                        for (int b = 0; b < page.getBlockCount(); b++) {
                            Object value = BlockUtils.toJavaObject(page.getBlock(b), p);
                            row.add(value instanceof BytesRef bytes ? bytes.utf8ToString() : value);
                        }
                        rows.add(row);
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertTrue("the read did not finish", operator.isFinished());
        }
        return rows;
    }

    /** The rows of {@code page}. A keyword is a {@link String}. */
    private static List<List<Object>> rows(Page page) {
        List<List<Object>> rows = new ArrayList<>();
        for (int p = 0; p < page.getPositionCount(); p++) {
            List<Object> row = new ArrayList<>();
            for (int b = 0; b < page.getBlockCount(); b++) {
                Object value = BlockUtils.toJavaObject(page.getBlock(b), p);
                row.add(value instanceof BytesRef bytes ? bytes.utf8ToString() : value);
            }
            rows.add(row);
        }
        return rows;
    }

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    /** Wraps the in-memory reader under the dataset's format name, and records each list of columns it is asked to expand. */
    private static final class RecordingReader implements NoConfigFormatReader {
        private final FormatReader delegate;
        private final List<List<DatasetField>> expansions;

        RecordingReader(FormatReader delegate, List<List<DatasetField>> expansions) {
            this.delegate = delegate;
            this.expansions = expansions;
        }

        @Override
        public FormatReader withExpansion(List<DatasetField> columns) {
            expansions.add(columns);
            FormatReader configured = delegate.withExpansion(columns);
            return configured == delegate ? this : new RecordingReader(configured, expansions);
        }

        @Override
        public FilterPushdownSupport filterPushdownSupport() {
            return delegate.filterPushdownSupport();
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            return delegate.read(object, context);
        }

        @Override
        public SourceMetadata metadata(StorageObject object) throws IOException {
            return delegate.metadata(object);
        }

        @Override
        public String formatName() {
            return "parquet";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".parquet");
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public void close() {}
    }

    /** Hands out the test's rows for any path. */
    private static final class RowsProvider implements StorageProvider {
        @Override
        public StorageObject newObject(StoragePath path) {
            return new InMemoryExpandingFormatReader.RowsObject(ROWS);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return newObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return newObject(path);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean exists(StoragePath path) {
            return true;
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }
}
