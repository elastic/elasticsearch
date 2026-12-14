/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.grok.MatcherWatchdog;
import org.elasticsearch.node.Node;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetFormatReader;
import org.elasticsearch.xpack.esql.datasource.parquet.PlainCompressionCodecFactory;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ElementRead;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.OutputExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;

/**
 * {@code NESTED_EXPAND} of a Parquet list-of-objects column, from a logical plan over real files to the rows the drivers give:
 * the plan goes through the local optimizers, which stamp the scan with the element read, then {@link LocalExecutionPlanner},
 * then real drivers reading the files through {@link FileSourceFactory}.
 * <p>
 * In the Parquet plugin's tests because the ES|QL module's unit tests have no Parquet reader, and in the package of
 * {@link FileSourceFactory} because its constructors are package-private. The files live in memory behind a test storage
 * provider; everything from the reader up is the production path.
 */
public class NestedExpandDatasetEndToEndTests extends ESTestCase {
    private static final String ITEMS_LIST = "optional group items (LIST) { repeated group list { optional group element { "
        + "optional binary sku (STRING); optional int64 qty; } } }";
    private static final String WITH_ITEMS = "message m { optional int64 id; optional binary name (STRING); " + ITEMS_LIST + " }";
    /** The same columns as {@link #WITH_ITEMS} in another order, so the file's columns are mapped to the query's. */
    private static final String REORDERED = "message m { " + ITEMS_LIST + " optional binary name (STRING); optional int64 id; }";
    private static final String DIR = "s3://bucket/data/";
    private static final String WITHOUT_ITEMS = "message m { optional int64 id; optional binary name (STRING); }";

    /** One parent per case: no list, an empty list, an element with a null field, several elements. */
    private static final List<List<Object[]>> WORKED_EXAMPLE = Arrays.asList(
        null,
        List.of(),
        List.<Object[]>of(new Object[] { "a", null }),
        List.of(new Object[] { "b", 1L }, new Object[] { "c", 2L }, new Object[] { null, 3L })
    );

    public void testWorkedExample() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE, 100);
        Run run = run(dir, Query.EXPAND, 1000);
        assertThat(
            run.rows,
            equalTo(
                List.of(
                    List.of("0", "null", "null", "null"),
                    List.of("1", "null", "null", "null"),
                    List.of("2", "a", "null", "null"),
                    List.of("3", "b", "1", "null"),
                    List.of("3", "c", "2", "null"),
                    List.of("3", "null", "3", "null")
                )
            )
        );
        ExternalSourceExec scan = run.plan.collect(ExternalSourceExec.class).getFirst();
        ElementRead read = new ElementRead(
            "items",
            List.of(DatasetField.value("qty", DataType.LONG, true), DatasetField.value("sku", DataType.KEYWORD, true))
        );
        assertThat(scan.elementReads(), equalTo(List.of(read)));
    }

    public void testParentFilterIsPushedToTheScan() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE, 100);
        Run run = run(dir, Query.FILTERED_EXPAND, 1000);
        assertThat(run.plan.collect(ExternalSourceExec.class).getFirst().pushedFilter(), notNullValue());
        assertThat(
            run.rows,
            equalTo(
                List.of(
                    List.of("2", "a", "null", "null"),
                    List.of("3", "b", "1", "null"),
                    List.of("3", "c", "2", "null"),
                    List.of("3", "null", "3", "null")
                )
            )
        );
    }

    /** One file lacks the column: its parents read as having no elements, without failing the query. */
    public void testFileWithoutTheCollection() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE.subList(3, 4), 100);
        write(dir, "b.parquet", WITHOUT_ITEMS, 10, Arrays.asList(null, null), 100);
        Run run = run(dir, Query.EXPAND, 1000);
        assertThat(
            sorted(run.rows),
            equalTo(
                List.of(
                    List.of("0", "b", "1", "null"),
                    List.of("0", "c", "2", "null"),
                    List.of("0", "null", "3", "null"),
                    List.of("10", "null", "null", "null"),
                    List.of("11", "null", "null", "null")
                )
            )
        );
    }

    /** A file whose columns are in another order: its pages go through the schema adaptation, which keeps the packed block. */
    public void testFileNeedingSchemaAdaptation() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE.subList(2, 3), 100);
        write(dir, "b.parquet", REORDERED, 10, WORKED_EXAMPLE.subList(3, 4), 100);
        Run run = run(dir, Query.EXPAND, 1000);
        assertThat(
            sorted(run.rows),
            equalTo(
                List.of(
                    List.of("0", "a", "null", "null"),
                    List.of("10", "b", "1", "null"),
                    List.of("10", "c", "2", "null"),
                    List.of("10", "null", "3", "null")
                )
            )
        );
    }

    public void testManyRowGroupsAndSmallBatches() throws IOException {
        int parents = 500;
        List<List<Object[]>> lists = new ArrayList<>(parents);
        List<List<String>> expected = new ArrayList<>();
        for (int p = 0; p < parents; p++) {
            List<Object[]> elements = new ArrayList<>();
            for (int e = 0; e < p % 4; e++) {
                elements.add(new Object[] { "s" + p + "_" + e, (long) e });
                expected.add(List.of(Integer.toString(p), "s" + p + "_" + e, Integer.toString(e), "null"));
            }
            if (elements.isEmpty()) {
                expected.add(List.of(Integer.toString(p), "null", "null", "null"));
            }
            lists.add(elements);
        }
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, lists, 37);
        Run run = run(dir, Query.EXPAND, 7);
        assertThat(run.rows, equalTo(expected));
        assertTrue("expected pages of at most the page size, got " + run.pageSizes, run.pageSizes.stream().allMatch(size -> size <= 7));
    }

    /** Without the expand nothing asks for the elements, and the query reads its columns as it always has. */
    public void testQueryWithoutTheExpandIsUnchanged() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE, 100);
        Run run = run(dir, Query.NO_EXPAND, 1000);
        assertThat(run.rows, equalTo(List.of(List.of("0", "name0"), List.of("1", "name1"), List.of("2", "name2"), List.of("3", "name3"))));
        assertThat(run.plan.collect(ExternalSourceExec.class).getFirst().elementReads(), equalTo(List.of()));
    }

    private enum Query {
        EXPAND,
        FILTERED_EXPAND,
        NO_EXPAND
    }

    private record Run(PhysicalPlan plan, List<List<String>> rows, List<Integer> pageSizes) {}

    /** Plans {@code query} over the Parquet files in {@code dir} as the data node does, and runs it with real drivers. */
    private Run run(Map<String, byte[]> dir, Query query, int pageSize) throws IOException {
        StorageProviderRegistry storage = new StorageProviderRegistry(Settings.EMPTY);
        storage.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> new InMemoryStorage(dir)));
        FormatReaderRegistry formats = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formats.registerLazy(
            "parquet",
            (settings, blockFactory) -> new ParquetFormatReader(settings, blockFactory),
            Settings.EMPTY,
            TestBlockFactory.getNonBreakingInstance()
        );
        formats.registerExtension(".parquet", "parquet");
        FileSourceFactory files = new FileSourceFactory(storage, formats, new DecompressionCodecRegistry(), Settings.EMPTY);

        Map<StoragePath, SourceMetadata> perFile = new LinkedHashMap<>();
        List<StorageEntry> entries = new ArrayList<>();
        for (Map.Entry<String, byte[]> file : dir.entrySet()) {
            StoragePath storagePath = StoragePath.of(DIR + file.getKey());
            perFile.put(storagePath, files.resolveMetadata(storagePath.toString(), Map.of()));
            entries.add(new StorageEntry(storagePath, file.getValue().length, Instant.EPOCH));
        }
        SchemaReconciliation.Result reconciled = SchemaReconciliation.reconcileUnionByName(perFile, warning -> {});
        String glob = DIR + "*.parquet";
        List<DatasetField> schema = reconciled.unifiedSchema().attributes();
        List<Attribute> output = Analyzer.datasetFieldsAsAttributes(Source.EMPTY, schema);
        ExternalRelation relation = new ExternalRelation(
            Source.EMPTY,
            glob,
            new SimpleSourceMetadata(schema, "parquet", glob),
            output,
            GlobExpander.fileListOf(entries, glob),
            reconciled.perFileInfo()
        );

        Attribute id = column(output, "id");
        Attribute items = column(output, "items");
        LogicalPlan plan = switch (query) {
            case EXPAND -> expand(relation, id, items);
            case FILTERED_EXPAND -> expand(new Filter(Source.EMPTY, relation, new GreaterThan(Source.EMPTY, id, literal(1L))), id, items);
            case NO_EXPAND -> new Project(Source.EMPTY, relation, List.of(id, column(output, "name")));
        };

        Configuration configuration = EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put("page_size", pageSize).build()));
        PhysicalPlan local = PlannerUtils.localPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            configuration,
            FoldContext.small(),
            new FragmentExec(plan),
            SearchStats.EMPTY,
            formats,
            null
        );
        ConcurrentLinkedQueue<List<String>> rows = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<Integer> pageSizes = new ConcurrentLinkedQueue<>();
        OutputExec root = new OutputExec(local, page -> {
            try {
                pageSizes.add(page.getPositionCount());
                rows.addAll(rows(page));
            } finally {
                page.releaseBlocks();
            }
        });
        OperatorFactoryRegistry operators = new OperatorFactoryRegistry(Map.of("parquet", files), Map.of(), Runnable::run);
        LocalExecutionPlanner.LocalExecutionPlan executable = planner(configuration, operators).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            root,
            EmptyIndexedByShardId.instance(),
            false
        );
        List<Driver> drivers = executable.createDrivers("test");
        new TestDriverRunner().run(drivers);
        return new Run(local, new ArrayList<>(rows), new ArrayList<>(pageSizes));
    }

    /** {@code id, items.sku, items.qty, items}: the expanded rows, with the collection column carried to the output. */
    private static LogicalPlan expand(LogicalPlan child, Attribute id, Attribute items) {
        Attribute sku = new ReferenceAttribute(Source.EMPTY, "items.sku", DataType.KEYWORD);
        Attribute qty = new ReferenceAttribute(Source.EMPTY, "items.qty", DataType.LONG);
        NestedExpand expand = new NestedExpand(Source.EMPTY, child, null, "items", List.of(sku, qty), List.of("sku", "qty"), items);
        return new Project(Source.EMPTY, expand, List.of(id, sku, qty, items));
    }

    private LocalExecutionPlanner planner(Configuration configuration, OperatorFactoryRegistry operators) {
        return new LocalExecutionPlanner(
            "test",
            "",
            null,
            BigArrays.NON_RECYCLING_INSTANCE,
            TestBlockFactory.getNonBreakingInstance(),
            Settings.builder()
                .put(ClusterName.CLUSTER_NAME_SETTING.getKey(), "test-cluster")
                .put(Node.NODE_NAME_SETTING.getKey(), "node-1")
                .put(Federation.FEDERATION_ENABLED.getKey(), true)
                .build(),
            configuration,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            ProjectMetadata.builder(ProjectId.DEFAULT).build(),
            // No index in these plans: the providers are only asked for the analysis registry, which nothing here uses.
            new EsPhysicalOperationProviders(
                FoldContext.small(),
                configuration,
                EmptyIndexedByShardId.instance(),
                null,
                PlannerSettings.DEFAULTS,
                () -> 0L,
                QueryWarnings.EMIT
            ),
            operators,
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

    /** Each row of {@code page} as the string form of its values, {@code "null"} for a null. */
    private static List<List<String>> rows(Page page) {
        List<List<String>> rows = new ArrayList<>(page.getPositionCount());
        for (int p = 0; p < page.getPositionCount(); p++) {
            List<String> row = new ArrayList<>(page.getBlockCount());
            for (int b = 0; b < page.getBlockCount(); b++) {
                row.add(value(page.getBlock(b), p));
            }
            rows.add(row);
        }
        return rows;
    }

    private static String value(Block block, int position) {
        if (block.isNull(position)) {
            return "null";
        }
        int first = block.getFirstValueIndex(position);
        return switch (block) {
            case LongBlock longs -> Long.toString(longs.getLong(first));
            case BytesRefBlock bytes -> bytes.getBytesRef(first, new BytesRef()).utf8ToString();
            default -> throw new AssertionError("unexpected block " + block);
        };
    }

    private static List<List<String>> sorted(List<List<String>> rows) {
        List<List<String>> sorted = new ArrayList<>(rows);
        sorted.sort(Comparator.comparing((List<String> row) -> Long.parseLong(row.get(0))));
        return sorted;
    }

    private static Attribute column(List<Attribute> output, String name) {
        return output.stream().filter(a -> a.name().equals(name)).findFirst().orElseThrow();
    }

    private static Literal literal(long value) {
        return new Literal(Source.EMPTY, value, DataType.LONG);
    }

    /**
     * Writes one row per entry of {@code lists}, with ids from {@code firstId}: a null entry leaves the list out, and the file
     * closes a row group every {@code groupRows} rows. {@link #WITHOUT_ITEMS} files take the ids only.
     */
    private static void write(
        Map<String, byte[]> dir,
        String name,
        String schemaText,
        int firstId,
        List<List<Object[]>> lists,
        int groupRows
    ) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(schemaText);
        boolean hasItems = schema.containsField("items");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withPageRowCountLimit(groupRows)
                .withRowGroupRowCountLimit(groupRows)
                .build()
        ) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (int i = 0; i < lists.size(); i++) {
                Group row = factory.newGroup();
                row.add("id", (long) (firstId + i));
                row.add("name", "name" + (firstId + i));
                List<Object[]> elements = lists.get(i);
                if (hasItems && elements != null) {
                    Group list = row.addGroup("items");
                    for (Object[] values : elements) {
                        Group element = list.addGroup("list").addGroup("element");
                        if (values[0] != null) {
                            element.add("sku", (String) values[0]);
                        }
                        if (values[1] != null) {
                            element.add("qty", (Long) values[1]);
                        }
                    }
                }
                writer.write(row);
            }
        }
        dir.put(name, bytes.toByteArray());
    }

    private static OutputFile outputFile(ByteArrayOutputStream bytes) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return new PositionOutputStream() {
                    @Override
                    public long getPos() {
                        return bytes.size();
                    }

                    @Override
                    public void write(int b) {
                        bytes.write(b);
                    }

                    @Override
                    public void write(byte[] b, int off, int len) {
                        bytes.write(b, off, len);
                    }
                };
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return create(blockSizeHint);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }
        };
    }

    /** The test's files, in memory, under {@link #DIR}. Listing is not needed: the plan carries the file list. */
    private record InMemoryStorage(Map<String, byte[]> files) implements StorageProvider {
        @Override
        public StorageObject newObject(StoragePath path) {
            byte[] data = files.get(path.objectName());
            if (data == null) {
                throw new IllegalArgumentException("no test file [" + path + "]");
            }
            return new ByteArrayStorageObject(path, data, 0, data.length);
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
            return files.containsKey(path.objectName());
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }
}
