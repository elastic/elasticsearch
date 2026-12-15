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
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.exchange.ExchangeSink;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkHandler;
import org.elasticsearch.compute.operator.exchange.ExchangeSource;
import org.elasticsearch.compute.operator.exchange.ExchangeSourceHandler;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.grok.MatcherWatchdog;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.node.Node;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedField;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetFormatReader;
import org.elasticsearch.xpack.esql.datasource.parquet.PlainCompressionCodecFactory;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ElementRead;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LoadNestedFromDataset;
import org.elasticsearch.xpack.esql.plan.QueryPlan;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.physical.EstimatesRowSize;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.OutputExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.FetchOperatorProvider;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.Versioned;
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
import java.util.function.Supplier;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;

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
    /** {@link #WITH_ITEMS} with a list {@code parts} inside each element, which the writer fills with one value. */
    private static final String WITH_PARTS = "message m { optional int64 id; optional binary name (STRING); "
        + "optional group items (LIST) { repeated group list { optional group element { optional binary sku (STRING); "
        + "optional int64 qty; optional group parts (LIST) { repeated group list { optional int64 element; } } } } } }";
    private static final String WITHOUT_ITEMS = "message m { optional int64 id; optional binary name (STRING); }";
    /**
     * {@link #WITH_ITEMS} and a second list of objects, {@code tags}: parent {@code i} has the tag {@code t<i>}, and for an odd
     * {@code i} also {@code u<i>}.
     */
    private static final String WITH_ITEMS_AND_TAGS = "message m { optional int64 id; optional binary name (STRING); "
        + ITEMS_LIST
        + " optional group tags (LIST) { repeated group list { optional group element { optional binary label (STRING); } } } }";

    /** One parent per case: no list, an empty list, an element with a null field, several elements. */
    private static final List<List<Object[]>> WORKED_EXAMPLE = Arrays.asList(
        null,
        List.of(),
        List.<Object[]>of(new Object[] { "a", null }),
        List.of(new Object[] { "b", 1L }, new Object[] { "c", 2L }, new Object[] { null, 3L })
    );

    @Override
    protected List<String> filteredWarnings() {
        return EsqlTestUtils.withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testWorkedExample() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE, 100);
        Run run = run(dir, Query.EXPAND, 1000);
        assertThat(
            run.rows,
            equalTo(
                List.of(
                    List.of("0", "null", "null"),
                    List.of("1", "null", "null"),
                    List.of("2", "a", "null"),
                    List.of("3", "b", "1"),
                    List.of("3", "c", "2"),
                    List.of("3", "null", "3")
                )
            )
        );
        ExternalSourceExec scan = run.plan.collect(ExternalSourceExec.class).getFirst();
        ElementRead read = new ElementRead(
            "items",
            List.of(DatasetField.value("sku", DataType.KEYWORD, true), DatasetField.value("qty", DataType.LONG, true))
        );
        assertThat(scan.elementReads(), equalTo(List.of(read)));
    }

    /**
     * A data node's read: the file arrives as a split from the production split discovery, and a file whose columns are the
     * query's carries no mapping, so its pages skip schema adaptation and reach the expand as the reader packed them.
     */
    public void testSplitOfAFileWithTheQuerysColumns() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE, 100);
        Run run = run(dir, Query.EXPAND, 1000, Options.SPLITS);
        ExternalSourceExec scan = run.plan.collect(ExternalSourceExec.class).getFirst();
        assertThat(scan.splits().size(), equalTo(1));
        FileSplit split = (FileSplit) scan.splits().getFirst();
        assertNull("a file with the query's columns is not mapped", split.columnMapping());
        assertThat(split.readSchema(), notNullValue());
        assertThat(
            run.rows,
            equalTo(
                List.of(
                    List.of("0", "null", "null"),
                    List.of("1", "null", "null"),
                    List.of("2", "a", "null"),
                    List.of("3", "b", "1"),
                    List.of("3", "c", "2"),
                    List.of("3", "null", "3")
                )
            )
        );
    }

    /** Two expands of two collections: each parent gives the product of its two element lists. */
    public void testTwoExpandsOfTwoCollections() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS_AND_TAGS, 0, WORKED_EXAMPLE.subList(2, 4), 100);
        Run run = run(dir, Query.TWO_EXPANDS, 1000);
        assertThat(
            run.rows,
            equalTo(
                List.of(
                    List.of("0", "a", "null", "t0"),
                    List.of("1", "b", "1", "t1"),
                    List.of("1", "b", "1", "u1"),
                    List.of("1", "c", "2", "t1"),
                    List.of("1", "c", "2", "u1"),
                    List.of("1", "null", "3", "t1"),
                    List.of("1", "null", "3", "u1")
                )
            )
        );
        ExternalSourceExec scan = run.plan.collect(ExternalSourceExec.class).getFirst();
        assertThat(scan.elementReads().stream().map(ElementRead::column).sorted().toList(), equalTo(List.of("items", "tags")));
    }

    /** An expand none of whose children is read still gives one row per element, and asks the scan for no field. */
    public void testExpandWithoutChildrenCountsElements() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE, 100);
        Run run = run(dir, Query.EXPAND_WITHOUT_CHILDREN, 1000);
        assertThat(run.rows, equalTo(List.of(List.of("0"), List.of("1"), List.of("2"), List.of("3"), List.of("3"), List.of("3"))));
        ExternalSourceExec scan = run.plan.collect(ExternalSourceExec.class).getFirst();
        assertThat(scan.elementReads(), equalTo(List.of(new ElementRead("items", List.of()))));
    }

    /**
     * Two children of one path: the scan reads the field once, and both columns carry it. The local logical optimizer does
     * not keep two children of one path, so the second child is added to the physical plan, which is then stamped again.
     */
    public void testDuplicatePath() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE.subList(3, 4), 100);
        Run run = run(dir, Query.EXPAND, 1000, Options.DUPLICATE_SKU);
        assertThat(run.rows, equalTo(List.of(List.of("0", "b", "b"), List.of("0", "c", "c"), List.of("0", "null", "null"))));
        ExternalSourceExec scan = run.plan.collect(ExternalSourceExec.class).getFirst();
        assertThat(
            scan.elementReads(),
            equalTo(
                List.of(
                    new ElementRead(
                        "items",
                        List.of(DatasetField.value("sku", DataType.KEYWORD, true), DatasetField.value("qty", DataType.LONG, true))
                    )
                )
            )
        );
    }

    /**
     * A reader that cannot pack elements refuses the request when the operator is built. The plan-time check refuses the
     * same format earlier; this is what still refuses if that check is bypassed, as it is here by planning with a registry
     * that holds the Parquet reader and executing with one that does not.
     */
    public void testReaderThatCannotPackElementsRefusesAtRuntime() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE, 100);
        UnsupportedOperationException e = expectThrows(
            UnsupportedOperationException.class,
            () -> run(dir, Query.EXPAND, 1000, Options.READER_WITHOUT_ELEMENTS)
        );
        assertThat(e.getMessage(), equalTo("format [parquet] cannot read the elements of [items]"));
    }

    /**
     * The expansion's pages hold its output and nothing else: the list column, whose elements were expanded, is gone, and
     * {@code name}, which nothing reads, was never loaded.
     */
    public void testPagesHoldTheExpansionsOutput() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE, 100);
        Run run = run(dir, Query.EXPAND, 1000, Options.NO_PROJECTION_AFTER_EXPAND);
        assertThat(run.plan, instanceOf(NestedExpandExec.class));
        assertThat(names(run.plan.output()), equalTo(List.of("id", "items.sku", "items.qty")));
        assertThat(
            run.rows,
            equalTo(
                List.of(
                    List.of("0", "null", "null"),
                    List.of("1", "null", "null"),
                    List.of("2", "a", "null"),
                    List.of("3", "b", "1"),
                    List.of("3", "c", "2"),
                    List.of("3", "null", "3")
                )
            )
        );
    }

    public void testParentFilterIsPushedToTheScan() throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "a.parquet", WITH_ITEMS, 0, WORKED_EXAMPLE, 100);
        Run run = run(dir, Query.FILTERED_EXPAND, 1000);
        assertThat(run.plan.collect(ExternalSourceExec.class).getFirst().pushedFilter(), notNullValue());
        assertThat(
            run.rows,
            equalTo(List.of(List.of("2", "a", "null"), List.of("3", "b", "1"), List.of("3", "c", "2"), List.of("3", "null", "3")))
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
                    List.of("0", "b", "1"),
                    List.of("0", "c", "2"),
                    List.of("0", "null", "3"),
                    List.of("10", "null", "null"),
                    List.of("11", "null", "null")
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
            equalTo(List.of(List.of("0", "a", "null"), List.of("10", "b", "1"), List.of("10", "c", "2"), List.of("10", "null", "3")))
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
                expected.add(List.of(Integer.toString(p), "s" + p + "_" + e, Integer.toString(e)));
            }
            if (elements.isEmpty()) {
                expected.add(List.of(Integer.toString(p), "null", "null"));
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

    /** The orders of the worked example: 101 and 102 with items, 103 with an empty list, 104 with one item. */
    private static final List<List<Object[]>> ORDERS = List.of(
        List.of(new Object[] { "A", 200L }, new Object[] { "B", 640L }),
        List.of(new Object[] { "C", 120L }, new Object[] { "A", 500L }, new Object[] { "D", 275L }),
        List.of(),
        List.<Object[]>of(new Object[] { "B", 350L })
    );

    /** The query text, from the parser to the rows: each order once per item, and the order without items once, with nulls. */
    public void testQuery() throws IOException {
        QueryRun run = query(orders(WITH_ITEMS), "FROM orders | NESTED_EXPAND items | KEEP id, items.sku, items.qty");
        assertThat(run.names, equalTo(List.of("id", "items.sku", "items.qty")));
        assertThat(
            run.sortedRows(),
            equalTo(
                List.of(
                    List.of("101", "A", "200"),
                    List.of("101", "B", "640"),
                    List.of("102", "C", "120"),
                    List.of("102", "A", "500"),
                    List.of("102", "D", "275"),
                    List.of("103", "null", "null"),
                    List.of("104", "B", "350")
                )
            )
        );
        ExternalSourceExec scan = run.dataNodePlan.collect(ExternalSourceExec.class).getFirst();
        ElementRead read = new ElementRead(
            "items",
            List.of(DatasetField.value("qty", DataType.LONG, true), DatasetField.value("sku", DataType.KEYWORD, true))
        );
        assertThat(scan.elementReads(), equalTo(List.of(read)));
    }

    public void testParentFilterBeforeTheExpansion() throws IOException {
        QueryRun run = query(orders(WITH_ITEMS), "FROM orders | WHERE id > 101 | NESTED_EXPAND items | KEEP id, items.sku, items.qty");
        assertThat(
            run.sortedRows(),
            equalTo(
                List.of(
                    List.of("102", "C", "120"),
                    List.of("102", "A", "500"),
                    List.of("102", "D", "275"),
                    List.of("103", "null", "null"),
                    List.of("104", "B", "350")
                )
            )
        );
    }

    public void testChildFilterAfterTheExpansion() throws IOException {
        QueryRun run = query(
            orders(WITH_ITEMS),
            "FROM orders | NESTED_EXPAND items | WHERE items.qty > 400 | KEEP id, items.sku, items.qty"
        );
        assertThat(run.sortedRows(), equalTo(List.of(List.of("101", "B", "640"), List.of("102", "A", "500"))));
    }

    /** {@code KEEP *} after the expansion keeps the parent columns and the children; the list column is not one of them. */
    public void testKeepAllAfterTheExpansion() throws IOException {
        QueryRun run = query(orders(WITH_ITEMS), "FROM orders | NESTED_EXPAND items | KEEP *");
        assertThat(run.names, equalTo(List.of("id", "name", "items.qty", "items.sku")));
        assertThat(
            run.sortedRows(),
            equalTo(
                List.of(
                    List.of("101", "name101", "200", "A"),
                    List.of("101", "name101", "640", "B"),
                    List.of("102", "name102", "120", "C"),
                    List.of("102", "name102", "500", "A"),
                    List.of("102", "name102", "275", "D"),
                    List.of("103", "name103", "null", "null"),
                    List.of("104", "name104", "350", "B")
                )
            )
        );
    }

    /** Without a projection after it, the expansion's own columns are what the data node sends: the list column is not one. */
    public void testNothingAfterTheExpansion() throws IOException {
        QueryRun run = query(orders(WITH_ITEMS), "FROM orders | NESTED_EXPAND items");
        assertThat(run.names, equalTo(List.of("id", "name", "items.qty", "items.sku")));
        assertThat(
            run.sortedRows(),
            equalTo(
                List.of(
                    List.of("101", "name101", "200", "A"),
                    List.of("101", "name101", "640", "B"),
                    List.of("102", "name102", "120", "C"),
                    List.of("102", "name102", "500", "A"),
                    List.of("102", "name102", "275", "D"),
                    List.of("103", "name103", "null", "null"),
                    List.of("104", "name104", "350", "B")
                )
            )
        );
    }

    /** The aggregation splits between the data node and the coordinator; the order without items is one row of the null group. */
    public void testStatsAfterTheExpansion() throws IOException {
        QueryRun run = query(orders(WITH_ITEMS), "FROM orders | NESTED_EXPAND items | STATS c = COUNT(*) BY items.sku | SORT items.sku");
        assertThat(run.names, equalTo(List.of("c", "items.sku")));
        assertThat(
            run.rows,
            equalTo(List.of(List.of("2", "A"), List.of("2", "B"), List.of("1", "C"), List.of("1", "D"), List.of("1", "null")))
        );
    }

    /** A sorted top-N runs on the coordinator, where the list column's elements are not read, so planning refuses it by name. */
    public void testTopNBeforeTheExpansionIsRefused() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> query(orders(WITH_ITEMS), "FROM orders | SORT id | LIMIT 2 | NESTED_EXPAND items")
        );
        assertThat(e.getMessage(), equalTo("NESTED_EXPAND must run on the data nodes, so it cannot follow [SORT id]"));
    }

    public void testTwoExpansionsOfTwoLists() throws IOException {
        QueryRun run = query(
            orders(WITH_ITEMS_AND_TAGS),
            "FROM orders | NESTED_EXPAND items | NESTED_EXPAND tags | KEEP id, items.sku, tags.label"
        );
        assertThat(
            run.sortedRows(),
            equalTo(
                List.of(
                    List.of("101", "A", "t101"),
                    List.of("101", "A", "u101"),
                    List.of("101", "B", "t101"),
                    List.of("101", "B", "u101"),
                    List.of("102", "C", "t102"),
                    List.of("102", "A", "t102"),
                    List.of("102", "D", "t102"),
                    List.of("103", "null", "t103"),
                    List.of("103", "null", "u103"),
                    List.of("104", "B", "t104")
                )
            )
        );
        assertThat(
            run.dataNodePlan.collect(ExternalSourceExec.class)
                .getFirst()
                .elementReads()
                .stream()
                .map(ElementRead::column)
                .sorted()
                .toList(),
            equalTo(List.of("items", "tags"))
        );
    }

    /**
     * A list inside the element is a field of an unsupported type: after the expansion it is a column of that type, which
     * reads as null, and the expansion still gives each item its row.
     */
    public void testListInsideTheElementReadsAsNull() throws IOException {
        QueryRun run = query(orders(WITH_PARTS), "FROM orders | NESTED_EXPAND items | KEEP id, items.sku, items.parts");
        assertThat(run.names, equalTo(List.of("id", "items.sku", "items.parts")));
        assertThat(run.types, equalTo(List.of(DataType.LONG, DataType.KEYWORD, DataType.UNSUPPORTED)));
        assertThat(
            run.sortedRows(),
            equalTo(
                List.of(
                    List.of("101", "A", "null"),
                    List.of("101", "B", "null"),
                    List.of("102", "C", "null"),
                    List.of("102", "A", "null"),
                    List.of("102", "D", "null"),
                    List.of("103", "null", "null"),
                    List.of("104", "B", "null")
                )
            )
        );
    }

    private static Map<String, byte[]> orders(String schema) throws IOException {
        Map<String, byte[]> dir = new LinkedHashMap<>();
        write(dir, "orders.parquet", schema, 101, ORDERS, 100);
        return dir;
    }

    /**
     * What a query gave: its column names, its rows, and the data node's plan as it ran, after it crossed the wire and was
     * planned locally.
     */
    private record QueryRun(List<String> names, List<DataType> types, List<List<String>> rows, PhysicalPlan dataNodePlan) {
        /** The rows ordered by id, keeping the order the expansion gave each order's rows. */
        List<List<String>> sortedRows() {
            return sorted(rows);
        }
    }

    /**
     * Runs {@code esql} over the Parquet files in {@code dir}, read as the dataset {@code orders}, through every stage a query
     * takes: parsing, the dataset rewrite, analysis, logical optimization, mapping, physical optimization, the split into the
     * coordinator's and the data node's plans, the data node's plan through the wire format, local planning on each side, and
     * real drivers joined by an exchange.
     * <p>
     * What the dataset resolution would do with I/O, listing the files and reading their footers, is done here by the same
     * calls the existing cases make ({@link FileSourceFactory#resolveMetadata} and the schema reconciliation), because the
     * resolver lists through a storage provider and these files live in memory without a listing.
     */
    private QueryRun query(Map<String, byte[]> dir, String esql) throws IOException {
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
        ExternalSourceMetadata metadata = new ExternalSourceMetadata() {
            @Override
            public String location() {
                return glob;
            }

            @Override
            public List<DatasetField> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }
        };
        ExternalSourceResolution.ResolvedSource resolved = new ExternalSourceResolution.ResolvedSource(
            metadata,
            GlobExpander.fileListOf(entries, glob),
            reconciled.perFileInfo()
        );
        ProjectMetadata project = ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("store", new DataSource("store", "test", null, Map.of()))))
            .datasets(Map.of("orders", new Dataset("orders", new DataSourceReference("store"), glob, null, Map.of())))
            .build();

        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        Configuration configuration = EsqlTestUtils.configuration(new QueryPragmas(Settings.EMPTY), esql);
        TransportVersion version = TransportVersion.current();
        LogicalPlan parsed = EsqlTestUtils.rewriteDatasetsUnsecured(
            EsqlTestUtils.TEST_PARSER.parseQuery(esql),
            project,
            TestIndexNameExpressionResolver.newInstance(),
            false
        );
        LogicalPlan analyzed = EsqlTestUtils.analyzer()
            .configuration(configuration)
            .projectMetadata(project)
            .minimumTransportVersion(version)
            .externalSourceResolution(EsqlTestUtils.externalResolutionFor(project, Map.of(glob, resolved)))
            .buildAnalyzer()
            .analyze(parsed);
        LogicalPlan optimized = new LogicalPlanOptimizer(
            new LogicalOptimizerContext(configuration, FoldContext.small(), version, EsqlFlags.DEFAULTS)
        ).optimize(analyzed);
        PhysicalPlan mapped = new Mapper().map(new Versioned<>(optimized, version));
        PhysicalPlan physical = EstimatesRowSize.estimateRowSize(
            0,
            new PhysicalPlanOptimizer(new PhysicalOptimizerContext(configuration, version)).optimize(mapped)
        );
        Tuple<PhysicalPlan, PhysicalPlan> split = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(physical, configuration);
        assertThat("the dataset is read on a data node", split.v2(), notNullValue());
        // The coordinator discovers the splits and sends them with the plan; the plan's relation does not carry its file list
        List<ExternalRelation> relations = new ArrayList<>();
        split.v2().forEachDown(FragmentExec.class, f -> f.fragment().forEachDown(ExternalRelation.class, relations::add));
        assertThat(relations.size(), equalTo(1));
        ExternalRelation relation = relations.getFirst();
        List<ExternalSplit> splits = new FileSplitProvider().discoverSplits(
            new SplitDiscoveryContext(
                null,
                relation.fileList(),
                relation.schemaMap(),
                Map.of(),
                PartitionMetadata.EMPTY,
                List.of(),
                ExternalSchema.dataAttributesOf(relation.output())
            )
        ).splits();
        PhysicalPlan received = overTheWire(split.v2(), configuration);
        List<ExternalSplit> receivedSplits = overTheWire(splits, configuration);
        assertNoNestedScope(received);
        PhysicalPlan dataNodePlan = PlannerUtils.localPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            configuration,
            FoldContext.small(),
            received,
            SearchStats.EMPTY,
            formats,
            receivedSplits,
            null
        );
        for (ExternalSourceExec scan : dataNodePlan.collect(ExternalSourceExec.class)) {
            assertThat(names(scan.output()), everyItem(not(startsWith(NestedField.PREFIX))));
        }
        PhysicalPlan coordinatorPlan = PlannerUtils.localPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            configuration,
            FoldContext.small(),
            split.v1(),
            SearchStats.EMPTY,
            formats,
            List.of(),
            null
        );
        assertNoNestedScope(coordinatorPlan);

        OperatorFactoryRegistry operators = new OperatorFactoryRegistry(Map.of("parquet", files), Map.of(), Runnable::run);
        List<List<String>> rows = exchange(configuration, operators, dataNodePlan, coordinatorPlan);
        List<DataType> types = coordinatorPlan.output().stream().map(Attribute::dataType).toList();
        return new QueryRun(names(coordinatorPlan.output()), types, rows, dataNodePlan);
    }

    /**
     * Runs {@code dataNodePlan}, whose root is an exchange sink, and {@code coordinatorPlan}, which reads that exchange, with
     * real drivers, and gives the rows the coordinator outputs.
     */
    private List<List<String>> exchange(
        Configuration configuration,
        OperatorFactoryRegistry operators,
        PhysicalPlan dataNodePlan,
        PhysicalPlan coordinatorPlan
    ) {
        ExchangeSinkHandler sink = new ExchangeSinkHandler(between(1, 4), System::currentTimeMillis);
        ExchangeSourceHandler source = new ExchangeSourceHandler(between(1, 4), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        source.addRemoteSink(sink::fetchPageAsync, true, () -> {}, 1, ActionListener.noop());
        List<Driver> drivers = new ArrayList<>(
            planner(configuration, operators, null, () -> sink.createExchangeSink(() -> {})).plan(
                "data",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                dataNodePlan,
                EmptyIndexedByShardId.instance(),
                false
            ).createDrivers("data")
        );
        ConcurrentLinkedQueue<List<String>> rows = new ConcurrentLinkedQueue<>();
        OutputExec output = new OutputExec(coordinatorPlan, page -> {
            try {
                rows.addAll(rows(page));
            } finally {
                page.releaseBlocks();
            }
        });
        drivers.addAll(
            planner(configuration, operators, source::createExchangeSource, null).plan(
                "coordinator",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                output,
                EmptyIndexedByShardId.instance(),
                false
            ).createDrivers("coordinator")
        );
        new TestDriverRunner().run(drivers);
        return new ArrayList<>(rows);
    }

    /** {@code plan} as a data node reads it from the coordinator's request, with the ids a data node gives the attributes. */
    private static PhysicalPlan overTheWire(PhysicalPlan plan, Configuration configuration) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            new PlanStreamOutput(out, configuration).writeNamedWriteable(plan);
            NamedWriteableRegistry registry = SerializationTestUtils.writableRegistry();
            StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
            return new PlanStreamInput(in, registry, configuration).readNamedWriteable(PhysicalPlan.class);
        }
    }

    private static List<ExternalSplit> overTheWire(List<ExternalSplit> splits, Configuration configuration) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            new PlanStreamOutput(out, configuration).writeNamedWriteableCollection(splits);
            NamedWriteableRegistry registry = new NamedWriteableRegistry(List.of(FileSplit.ENTRY, CoalescedSplit.ENTRY));
            StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry);
            return new PlanStreamInput(in, registry, configuration).readNamedWriteableCollectionAsList(ExternalSplit.class);
        }
    }

    /** No node of {@code plan}, nor of a fragment it carries, outputs or reads an attribute of the nested scope. */
    private static void assertNoNestedScope(PhysicalPlan plan) {
        List<QueryPlan<?>> nodes = new ArrayList<>();
        plan.forEachDown(node -> {
            nodes.add(node);
            if (node instanceof FragmentExec fragment) {
                fragment.fragment().forEachDown(nodes::add);
            }
        });
        for (QueryPlan<?> node : nodes) {
            List<String> names = new ArrayList<>(names(node.output()));
            node.references().forEach(a -> names.add(a.name()));
            assertThat(node.nodeName(), names, everyItem(not(startsWith(NestedField.PREFIX))));
        }
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private enum Query {
        EXPAND,
        FILTERED_EXPAND,
        NO_EXPAND,
        TWO_EXPANDS,
        EXPAND_WITHOUT_CHILDREN
    }

    private enum Options {
        /** The fragment's file list, read file by file through the schema adaptation. */
        FILE_LIST,
        /** Splits from the production split discovery, as a data node is handed them. */
        SPLITS,
        /** Executed with a reader under the Parquet format name that cannot pack elements. */
        READER_WITHOUT_ELEMENTS,
        /**
         * The local plan without the projection the plan puts after the expansion, sent through an exchange, which reads the
         * expansion's pages by position.
         */
        NO_PROJECTION_AFTER_EXPAND,
        /** {@link Query#EXPAND} with a second child of path {@code sku}, output as {@code id, items.sku, items.sku_again}. */
        DUPLICATE_SKU
    }

    private record Run(PhysicalPlan plan, List<List<String>> rows, List<Integer> pageSizes) {}

    /** Plans {@code query} over the Parquet files in {@code dir} as the data node does, and runs it with real drivers. */
    private Run run(Map<String, byte[]> dir, Query query, int pageSize) throws IOException {
        return run(dir, query, pageSize, Options.FILE_LIST);
    }

    private Run run(Map<String, byte[]> dir, Query query, int pageSize, Options options) throws IOException {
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
        FileList fileList = GlobExpander.fileListOf(entries, glob);
        ExternalRelation relation = new ExternalRelation(
            Source.EMPTY,
            glob,
            new SimpleSourceMetadata(schema, "parquet", glob),
            output,
            fileList,
            reconciled.perFileInfo()
        );
        List<ExternalSplit> splits = List.of();
        if (options == Options.SPLITS) {
            splits = new FileSplitProvider().discoverSplits(
                new SplitDiscoveryContext(
                    null,
                    fileList,
                    reconciled.perFileInfo(),
                    Map.of(),
                    PartitionMetadata.EMPTY,
                    List.of(),
                    ExternalSchema.dataAttributesOf(output)
                )
            ).splits();
        }

        Attribute id = column(output, "id");
        Attribute items = column(output, "items");
        LogicalPlan plan = switch (query) {
            case EXPAND -> expand(relation, id, items);
            case FILTERED_EXPAND -> expand(new Filter(Source.EMPTY, relation, new GreaterThan(Source.EMPTY, id, literal(1L))), id, items);
            case NO_EXPAND -> new Project(Source.EMPTY, relation, List.of(id, column(output, "name")));
            case TWO_EXPANDS -> {
                Attribute sku = new ReferenceAttribute(Source.EMPTY, "items.sku", DataType.KEYWORD);
                Attribute qty = new ReferenceAttribute(Source.EMPTY, "items.qty", DataType.LONG);
                Attribute label = new ReferenceAttribute(Source.EMPTY, "tags.label", DataType.KEYWORD);
                NestedExpand inner = new NestedExpand(
                    Source.EMPTY,
                    relation,
                    null,
                    "items",
                    List.of(sku, qty),
                    List.of("sku", "qty"),
                    items
                );
                Attribute tags = column(output, "tags");
                NestedExpand outer = new NestedExpand(Source.EMPTY, inner, null, "tags", List.of(label), List.of("label"), tags);
                yield new Project(Source.EMPTY, outer, List.of(id, sku, qty, label));
            }
            case EXPAND_WITHOUT_CHILDREN -> new Project(
                Source.EMPTY,
                new NestedExpand(Source.EMPTY, relation, null, "items", List.of(), List.of(), items),
                List.of(id)
            );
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
            splits,
            null
        );
        if (options == Options.DUPLICATE_SKU) {
            local = duplicateSku(local, formats);
        }
        if (options == Options.NO_PROJECTION_AFTER_EXPAND) {
            local = local.transformDown(ProjectExec.class, p -> p.child() instanceof NestedExpandExec ? p.child() : p);
        }
        if (options == Options.NO_PROJECTION_AFTER_EXPAND) {
            // The exchange reads its pages by position, so a column the expansion's output does not have would shift the others
            OperatorFactoryRegistry operators = new OperatorFactoryRegistry(Map.of("parquet", files), Map.of(), Runnable::run);
            PhysicalPlan dataNodePlan = new ExchangeSinkExec(Source.EMPTY, local.output(), false, local);
            List<List<String>> rows = exchange(
                configuration,
                operators,
                dataNodePlan,
                new ExchangeSourceExec(Source.EMPTY, local.output(), false)
            );
            return new Run(local, rows, List.of());
        }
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
        if (options == Options.READER_WITHOUT_ELEMENTS) {
            FormatReaderRegistry plain = new FormatReaderRegistry(new DecompressionCodecRegistry());
            plain.registerLazy("parquet", (settings, blockFactory) -> new ReaderWithoutElements(), Settings.EMPTY, null);
            plain.registerExtension(".parquet", "parquet");
            files = new FileSourceFactory(storage, plain, new DecompressionCodecRegistry(), Settings.EMPTY);
        }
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

    /**
     * Rewrites the planned {@link Query#EXPAND} to output {@code id, items.sku, items.sku_again}, the second from its own child of
     * path {@code sku}, and stamps the scan again from scratch.
     */
    private static PhysicalPlan duplicateSku(PhysicalPlan local, FormatReaderRegistry formats) {
        Attribute again = new ReferenceAttribute(Source.EMPTY, "items.sku_again", DataType.KEYWORD);
        PhysicalPlan rewritten = local.transformUp(ExternalSourceExec.class, scan -> scan.withElementReads(List.of()))
            .transformUp(NestedExpandExec.class, expand -> {
                List<Attribute> expanded = new ArrayList<>(expand.expanded());
                expanded.add(again);
                List<String> paths = new ArrayList<>(expand.paths());
                paths.add("sku");
                return new NestedExpandExec(
                    expand.source(),
                    expand.child(),
                    expand.path(),
                    expanded,
                    paths,
                    expand.collection(),
                    expand.estimatedRowSize()
                );
            })
            .transformUp(ProjectExec.class, project -> {
                if (project.child() instanceof NestedExpandExec == false) {
                    return project;
                }
                List<NamedExpression> kept = new ArrayList<>();
                for (NamedExpression projection : project.projections()) {
                    if (projection.name().equals("id") || projection.name().equals("items.sku")) {
                        kept.add(projection);
                    }
                }
                kept.add(again);
                return new ProjectExec(project.source(), project.child(), kept);
            });
        LocalPhysicalOptimizerContext context = new LocalPhysicalOptimizerContext(
            null,
            null,
            null,
            FoldContext.small(),
            null,
            new ExternalOptimizerContext(formats)
        );
        return new LoadNestedFromDataset().apply(rewritten, context);
    }

    /** {@code id, items.sku, items.qty}: the expanded rows. The collection column is not an output of the expansion. */
    private static LogicalPlan expand(LogicalPlan child, Attribute id, Attribute items) {
        Attribute sku = new ReferenceAttribute(Source.EMPTY, "items.sku", DataType.KEYWORD);
        Attribute qty = new ReferenceAttribute(Source.EMPTY, "items.qty", DataType.LONG);
        NestedExpand expand = new NestedExpand(Source.EMPTY, child, null, "items", List.of(sku, qty), List.of("sku", "qty"), items);
        return new Project(Source.EMPTY, expand, List.of(id, sku, qty));
    }

    private LocalExecutionPlanner planner(Configuration configuration, OperatorFactoryRegistry operators) {
        return planner(configuration, operators, null, null);
    }

    private LocalExecutionPlanner planner(
        Configuration configuration,
        OperatorFactoryRegistry operators,
        @Nullable Supplier<ExchangeSource> exchangeSource,
        @Nullable Supplier<ExchangeSink> exchangeSink
    ) {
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
            exchangeSource,
            exchangeSink,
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
            // No index, so no _doc to fetch from
            FetchOperatorProvider.UNSUPPORTED,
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
                        if (element.getType().containsField("parts")) {
                            element.addGroup("parts").addGroup("list").add("element", 7L);
                        }
                    }
                }
                if (schema.containsField("tags")) {
                    int id = firstId + i;
                    Group tags = row.addGroup("tags");
                    tags.addGroup("list").addGroup("element").add("label", "t" + id);
                    if (id % 2 == 1) {
                        tags.addGroup("list").addGroup("element").add("label", "u" + id);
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

    /** A reader that keeps the default {@link FormatReader#withElementReads}, which refuses a request. It reads nothing. */
    private static final class ReaderWithoutElements implements NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException();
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
        public void close() {}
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
