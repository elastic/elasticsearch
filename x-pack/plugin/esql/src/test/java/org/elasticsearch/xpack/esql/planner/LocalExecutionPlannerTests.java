/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.TaskExecutionTimeTrackingEsThreadPoolExecutor;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromList;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneTopNSourceOperator;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperator;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.ColumnLoadOperator;
import org.elasticsearch.compute.operator.DistinctByOperator;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.FilterOperator;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.LocalSourceOperator;
import org.elasticsearch.compute.operator.MvExpandOperator;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.ProjectOperator;
import org.elasticsearch.compute.operator.RowInTableLookupOperator;
import org.elasticsearch.compute.operator.ScoreOperator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.operator.TimeSeriesCollapseOperator;
import org.elasticsearch.compute.operator.exchange.ExchangeSource;
import org.elasticsearch.compute.operator.lookup.LookupQueryOperator;
import org.elasticsearch.compute.operator.topn.DocVectorEncoder;
import org.elasticsearch.compute.operator.topn.NumericTopNOperator;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.compute.operator.topn.TopNOperator;
import org.elasticsearch.compute.operator.topn.TopNPreFilterOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.NoOpReleasable;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.grok.MatcherWatchdog;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.cache.query.TrivialQueryCachingPolicy;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.inference.InputType;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.node.Node;
import org.elasticsearch.plugins.ExtensiblePlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.xpack.encryption.spi.EncryptedData;
import org.elasticsearch.xpack.encryption.spi.EncryptionService;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.analysis.AnalyzerSettings;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperatorFactory;
import org.elasticsearch.xpack.esql.datasources.CoalescedSplit;
import org.elasticsearch.xpack.esql.datasources.DataSourceCapabilities;
import org.elasticsearch.xpack.esql.datasources.DataSourceCredentials;
import org.elasticsearch.xpack.esql.datasources.DataSourceModule;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.DeferredExtractionCapable;
import org.elasticsearch.xpack.esql.datasources.ExternalFieldExtractOperator;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.ExternalSliceQueue;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.elasticsearch.xpack.esql.datasources.FileMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.OperatorFactoryRegistry;
import org.elasticsearch.xpack.esql.datasources.PagedStatsFoldSpec;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.SourceExtractors;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SplitStats;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.SyntheticColumns;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorAware;
import org.elasticsearch.xpack.esql.datasources.spi.ConfigKeyValidator;
import org.elasticsearch.xpack.esql.datasources.spi.Connector;
import org.elasticsearch.xpack.esql.datasources.spi.ConnectorFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorFactoryProvider;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.TableCatalog;
import org.elasticsearch.xpack.esql.eql.EqlSourceOperator;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinct;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedExpandOperator;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.inference.InferenceService;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.inference.embedding.EmbeddingOperator;
import org.elasticsearch.xpack.esql.inference.textembedding.TextEmbeddingOperator;
import org.elasticsearch.xpack.esql.optimizer.TestPlannerOptimizer;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.ProjectAwayColumns;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinType;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.CopyingLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.DistinctByExec;
import org.elasticsearch.xpack.esql.plan.physical.EqlSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalFieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.MMRExec;
import org.elasticsearch.xpack.esql.plan.physical.MetricsInfoExec;
import org.elasticsearch.xpack.esql.plan.physical.MvExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.OutputExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.SampleExec;
import org.elasticsearch.xpack.esql.plan.physical.StreamingOutputExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesCollapseExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNPreFilterExec;
import org.elasticsearch.xpack.esql.plan.physical.UriPartsExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.DenseVectorExec;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.plugin.EsqlSearchExecutionContext;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.elasticsearch.xpack.esql.streaming.PageStreamPublisher;
import org.elasticsearch.xpack.esql.streaming.StreamingPageOperator;
import org.elasticsearch.xpack.spatial.SpatialPlugin;
import org.hamcrest.Matcher;
import org.junit.After;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.fieldAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.greaterThanOf;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.nestedAnalyzer;
import static org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures.itemsWithQty;
import static org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures.listOfStructs;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class LocalExecutionPlannerTests extends MapperServiceTestCase {

    @ParametersFactory
    public static Iterable<Object[]> parameters() throws Exception {
        List<Object[]> params = new ArrayList<>();
        params.add(new Object[] { false });
        params.add(new Object[] { true });
        return params;
    }

    private final QueryPragmas pragmas = new QueryPragmas(Settings.EMPTY);
    private final boolean estimatedRowSizeIsHuge;

    private Directory directory = newDirectory();
    private IndexReader reader;

    private final ArrayList<Releasable> releasables = new ArrayList<>();

    private Settings settings = SETTINGS;

    public LocalExecutionPlannerTests(@Name("estimatedRowSizeIsHuge") boolean estimatedRowSizeIsHuge) {
        this.estimatedRowSizeIsHuge = estimatedRowSizeIsHuge;
    }

    @Override
    protected Settings getIndexSettings() {
        return settings;
    }

    @Override
    protected Collection<Plugin> getPlugins() {
        var plugin = new SpatialPlugin();
        plugin.loadExtensions(new ExtensiblePlugin.ExtensionLoader() {
            @Override
            public <T> List<T> loadExtensions(Class<T> extensionPointType) {
                return List.of();
            }
        });

        return Collections.singletonList(plugin);
    }

    @After
    public void closeIndex() throws IOException {
        IOUtils.close(reader, directory, () -> Releasables.close(releasables), releasables::clear);
    }

    public void testLuceneSourceOperatorHugeRowSize() throws IOException {
        int estimatedRowSize = randomEstimatedRowSize(estimatedRowSizeIsHuge);
        LocalExecutionPlanner.LocalExecutionPlan plan = planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            new EsQueryExec(
                Source.EMPTY,
                EsIndexGenerator.esIndex("test").name(),
                IndexMode.STANDARD,
                List.of(),
                null,
                null,
                estimatedRowSize,
                List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
            ),
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertThat(plan.driverFactories.size(), lessThanOrEqualTo(pragmas.taskConcurrency()));
        LocalExecutionPlanner.DriverSupplier supplier = plan.driverFactories.get(0).driverSupplier();
        var factory = (LuceneSourceOperator.Factory) supplier.physicalOperation().sourceOperatorFactory;
        assertThat(factory.maxPageSize(), maxPageSizeMatcher(estimatedRowSizeIsHuge, estimatedRowSize));
        assertThat(factory.limit(), equalTo(Integer.MAX_VALUE));
    }

    public void testLuceneTopNSourceOperator() throws IOException {
        int estimatedRowSize = randomEstimatedRowSize(estimatedRowSizeIsHuge);
        FieldAttribute sortField = new FieldAttribute(
            Source.EMPTY,
            "field",
            new EsField("field", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        EsQueryExec.FieldSort sort = new EsQueryExec.FieldSort(sortField, Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        Literal limit = new Literal(Source.EMPTY, 10, DataType.INTEGER);
        LocalExecutionPlanner.LocalExecutionPlan plan = planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            new EsQueryExec(
                Source.EMPTY,
                EsIndexGenerator.esIndex("test").name(),
                IndexMode.STANDARD,
                List.of(),
                limit,
                List.of(sort),
                estimatedRowSize,
                List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
            ),
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertThat(plan.driverFactories.size(), lessThanOrEqualTo(pragmas.taskConcurrency()));
        LocalExecutionPlanner.DriverSupplier supplier = plan.driverFactories.get(0).driverSupplier();
        var factory = (LuceneTopNSourceOperator.Factory) supplier.physicalOperation().sourceOperatorFactory;
        assertThat(factory.maxPageSize(), maxPageSizeMatcher(estimatedRowSizeIsHuge, estimatedRowSize));
        assertThat(factory.limit(), equalTo(10));
    }

    public void testLuceneTopNSourceOperatorDistanceSort() throws IOException {
        int estimatedRowSize = randomEstimatedRowSize(estimatedRowSizeIsHuge);
        FieldAttribute sortField = new FieldAttribute(
            Source.EMPTY,
            "point",
            new EsField("point", DataType.GEO_POINT, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        EsQueryExec.GeoDistanceSort sort = new EsQueryExec.GeoDistanceSort(sortField, Order.OrderDirection.ASC, 1, -1);
        Literal limit = new Literal(Source.EMPTY, 10, DataType.INTEGER);
        LocalExecutionPlanner.LocalExecutionPlan plan = planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            new EsQueryExec(
                Source.EMPTY,
                EsIndexGenerator.esIndex("test").name(),
                IndexMode.STANDARD,
                List.of(),
                limit,
                List.of(sort),
                estimatedRowSize,
                List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
            ),
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertThat(plan.driverFactories.size(), lessThanOrEqualTo(pragmas.taskConcurrency()));
        LocalExecutionPlanner.DriverSupplier supplier = plan.driverFactories.get(0).driverSupplier();
        var factory = (LuceneTopNSourceOperator.Factory) supplier.physicalOperation().sourceOperatorFactory;
        assertThat(factory.maxPageSize(), maxPageSizeMatcher(estimatedRowSizeIsHuge, estimatedRowSize));
        assertThat(factory.limit(), equalTo(10));
    }

    public void testDriverClusterAndNodeName() throws IOException {
        int estimatedRowSize = randomEstimatedRowSize(estimatedRowSizeIsHuge);
        LocalExecutionPlanner.LocalExecutionPlan plan = planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            new EsQueryExec(
                Source.EMPTY,
                EsIndexGenerator.esIndex("test").name(),
                IndexMode.STANDARD,
                List.of(),
                null,
                null,
                estimatedRowSize,
                List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
            ),
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertThat(plan.driverFactories.size(), lessThanOrEqualTo(pragmas.taskConcurrency()));
        LocalExecutionPlanner.DriverSupplier supplier = plan.driverFactories.get(0).driverSupplier();
        assertThat(supplier.clusterName(), equalTo("dev-cluster"));
        assertThat(supplier.nodeName(), equalTo("node-1"));
    }

    public void testExternalSourceUsesSliceQueueWhenGenericFileListIsUnresolved() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        SourceOperatorFactoryProvider provider = capturingProvider(captured);
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run);

        List<Attribute> attrs = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        ExternalSplit child1 = new FileSplit(
            "file",
            StoragePath.of("s3://test-bucket/warehouse/stress/part-00000.csv"),
            0,
            10,
            ".csv",
            Map.of(),
            Map.of()
        );
        ExternalSplit child2 = new FileSplit(
            "file",
            StoragePath.of("s3://test-bucket/warehouse/stress/part-00001.csv"),
            0,
            10,
            ".csv",
            Map.of(),
            Map.of()
        );
        ExternalSplit coalesced = new CoalescedSplit("file", List.of(child1, child2));

        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://test-bucket/warehouse/stress/*.csv",
            "file",
            attrs,
            Map.of(),
            Map.of(),
            null,
            10
        ).withSplits(List.of(coalesced));

        planner(operatorFactoryRegistry).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            exec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );

        assertThat(captured.get(), notNullValue());
        assertThat(captured.get().sliceQueue(), notNullValue());
        assertThat(captured.get().sliceQueue().totalSlices(), equalTo(1));
    }

    private static final DatasetField ITEMS = itemsWithQty(DataType.LONG);

    private static ExternalSourceExec scanThatExpandsItems() {
        List<Attribute> attributes = List.of(
            new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG),
            new ReferenceAttribute(Source.EMPTY, "items.qty", DataType.LONG)
        );
        return new ExternalSourceExec(Source.EMPTY, "s3://test-bucket/f.parquet", "file", attributes, Map.of(), Map.of(), 10)
            .withExpandedColumns(List.of(ITEMS));
    }

    /** The column to expand reaches the reader's context next to the scan's columns, in a form the reader accepts. */
    public void testScanThatExpandsAColumnPassesItToTheReader() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        LocalExecutionPlanner planner = planner(capturingRegistry(captured));
        planner.plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            scanThatExpandsItems(),
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertThat(captured.get(), notNullValue());
        assertEquals(List.of(ITEMS), captured.get().expandedColumns());
        assertEquals(List.of("id", "items.qty"), captured.get().projectedColumns());
        ExpansionRequest.of(captured.get().expandedColumns().getFirst());
    }

    /** Two columns to expand reach the reader's context in the scan's order. */
    public void testScanThatExpandsTwoColumnsPassesThemInItsOrder() throws IOException {
        DatasetField tags = listOfStructs("tags", "code", DataType.KEYWORD);
        List<Attribute> attributes = List.of(
            new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG),
            new ReferenceAttribute(Source.EMPTY, "items.qty", DataType.LONG),
            new ReferenceAttribute(Source.EMPTY, "tags.code", DataType.KEYWORD)
        );
        ExternalSourceExec scan = new ExternalSourceExec(
            Source.EMPTY,
            "s3://test-bucket/f.parquet",
            "file",
            attributes,
            Map.of(),
            Map.of(),
            10
        );
        for (List<DatasetField> columns : List.of(List.of(ITEMS, tags), List.of(tags, ITEMS))) {
            AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
            planner(capturingRegistry(captured)).plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                scan.withExpandedColumns(columns),
                EmptyIndexedByShardId.instance(),
                randomBoolean()
            );
            assertEquals(columns, captured.get().expandedColumns());
        }
    }

    /**
     * A scan narrowed to no element field projects no column at all. The column to expand still reaches the reader, so the
     * read gives one row per element rather than one per file row.
     */
    public void testScanNarrowedToNoElementFieldStillPassesTheColumn() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        LocalExecutionPlanner planner = planner(capturingRegistry(captured));
        DatasetField noField = ITEMS.withChildFields(path -> false);
        ExternalSourceExec scan = new ExternalSourceExec(
            Source.EMPTY,
            "s3://test-bucket/f.parquet",
            "file",
            List.of(new ReferenceAttribute(Source.EMPTY, ProjectAwayColumns.ALL_FIELDS_PROJECTED, DataType.NULL)),
            Map.of(),
            Map.of(),
            10
        ).withExpandedColumns(List.of(noField));
        planner.plan("test", FoldContext.small(), PlannerSettings.DEFAULTS, scan, EmptyIndexedByShardId.instance(), randomBoolean());
        assertThat(captured.get(), notNullValue());
        assertEquals(List.of(), captured.get().projectedColumns());
        assertEquals(List.of(noField), captured.get().expandedColumns());
        ExpansionRequest.of(noField);
    }

    public void testScanThatExpandsNothingPassesNoColumn() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        LocalExecutionPlanner planner = planner(capturingRegistry(captured));
        planner.plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            scanThatExpandsItems().withExpandedColumns(List.of()),
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertEquals(List.of(), captured.get().expandedColumns());
    }

    /**
     * The planner refuses a scan that expands when its source type is not the file source. Only the file source hands the
     * columns to the reader, so any other would read the scan without expanding it.
     */
    public void testScanThatExpandsAColumnIsRefusedByASourceThatCannotExpand() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        LocalExecutionPlanner planner = planner(
            new OperatorFactoryRegistry(Map.of(), Map.of("file", capturingProvider(captured)), Runnable::run)
        );
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> planner.plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                scanThatExpandsItems(),
                EmptyIndexedByShardId.instance(),
                randomBoolean()
            )
        );
        assertEquals("source type [file] cannot expand [items]", e.getMessage());
        assertThat(captured.get(), nullValue());

        planner.plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            scanThatExpandsItems().withExpandedColumns(List.of()),
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertThat("with nothing to expand it reads as before", captured.get(), notNullValue());
    }

    /**
     * Captures the context the planner builds and claims to be the file source, the only one that expands. The real file
     * source factory is not reachable from this package.
     */
    private static OperatorFactoryRegistry capturingRegistry(AtomicReference<SourceOperatorContext> captured) {
        SourceOperatorFactoryProvider provider = capturingProvider(captured);
        return new OperatorFactoryRegistry(Map.of(), Map.of(), Runnable::run) {
            @Override
            public SourceOperator.SourceOperatorFactory factory(SourceOperatorContext context) {
                return provider.create(context);
            }

            @Override
            public boolean isFileSourceFactory(String sourceType) {
                return true;
            }
        };
    }

    /**
     * A Top-N sorted on an element field, such as {@code items.qty}, gives the reader no threshold. The reader would compare
     * it with the file's values, and {@code items.qty} is not a column of the file. A sort on a file column, such as
     * {@code id}, still gives one, and so does a sort on {@code items.qty} when the scan does not expand {@code items}.
     */
    public void testNoThresholdOnAFieldOfAnExpandedColumn() throws IOException {
        LocalExecutionPlanner testPlanner = expandingExternalTestPlanner();
        Attribute id = longField("id");
        Attribute qty = new ReferenceAttribute(Source.EMPTY, "items.qty", DataType.LONG);
        Attribute rowPosition = SyntheticColumns.newRowPositionMetadataAttribute(Source.EMPTY);
        List<ExternalSplit> splits = List.of(fileSplit("s3://bucket/a.parquet", List.of(id)));

        // The generic Top-N, which shares its bound with the readers through SharedMinCompetitive
        ExternalSourceExec plain = externalParquetSource(List.of(id, qty), splits);
        ExternalSourceExec expanding = plain.withExpandedColumns(List.of(ITEMS));
        assertThat(minCompetitive(testPlanner, ascTopN(expanding, qty, 10)), nullValue());
        assertThat(minCompetitive(testPlanner, ascTopN(expanding, id, 10)), notNullValue());
        assertThat(minCompetitive(testPlanner, ascTopN(plain, qty, 10)), notNullValue());
        // A declared rename: the column amount is items.qty in the file
        Attribute amount = new ReferenceAttribute(Source.EMPTY, "amount", DataType.LONG);
        ExternalSourceExec renamed = externalParquetSource(List.of(id, amount), splits).withDeclaredReadSpec(
            DeclaredReadSpec.of(Map.of("amount", "items.qty"))
        ).withExpandedColumns(List.of(ITEMS));
        assertThat(minCompetitive(testPlanner, ascTopN(renamed, amount, 10)), nullValue());

        // The numeric Top-N, which shares its bound through SharedNumericThreshold
        ExternalSourceExec narrowed = externalParquetSource(List.of(qty, rowPosition), splits);
        assertThat(numericThreshold(testPlanner, ascTopN(narrowed.withExpandedColumns(List.of(ITEMS)), qty, 10)), nullValue());
        assertThat(numericThreshold(testPlanner, ascTopN(narrowed, qty, 10)), notNullValue());
        ExternalSourceExec onId = externalParquetSource(List.of(id, rowPosition), splits).withExpandedColumns(
            List.of(ITEMS.withChildFields(path -> false))
        );
        assertThat(numericThreshold(testPlanner, ascTopN(onId, id, 10)), notNullValue());
    }

    private static SharedMinCompetitive.Supplier minCompetitive(LocalExecutionPlanner testPlanner, TopNExec topN) {
        return planSingleDriverOperator(testPlanner, topN, TopNOperator.TopNOperatorFactory.class).minCompetitive();
    }

    private static SharedNumericThreshold.Supplier numericThreshold(LocalExecutionPlanner testPlanner, TopNExec topN) {
        return planSingleDriverOperator(testPlanner, topN, NumericTopNOperator.NumericTopNOperatorFactory.class).thresholdSupplier();
    }

    /**
     * Regression guard for the multi-file over-read. When an instance is assigned splits AND also carries a
     * resolved {@link FileList} (the coordinator keeps one; data nodes don't), it must route through the
     * slice queue and read only the assigned splits — NOT fall through to the resolved-FileList multi-file
     * read, which would re-read the entire glob behind the splits and double-count rows that the slice-queue
     * instances also read. Before the fix, {@code useSliceQueue} was false for a single split + resolved
     * FileList, so {@code sliceQueue} was null here and the operator took the whole-glob path.
     */
    public void testExternalSourceUsesSliceQueueWhenResolvedFileListHasAssignedSplits() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        SourceOperatorFactoryProvider provider = capturingProvider(captured);
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run);

        List<Attribute> attrs = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        StoragePath p1 = StoragePath.of("s3://test-bucket/warehouse/stress/part-00000.csv");
        StoragePath p2 = StoragePath.of("s3://test-bucket/warehouse/stress/part-00001.csv");
        // Resolved FileList over both files — the shape a coordinator holds.
        FileList resolved = GlobExpander.fileListOf(
            List.of(new StorageEntry(p1, 10, Instant.EPOCH), new StorageEntry(p2, 10, Instant.EPOCH)),
            "s3://test-bucket/warehouse/stress/*.csv"
        );
        assertThat("precondition: FileList must be resolved", resolved.isResolved(), equalTo(true));

        // A single (coalesced) split assigned to this instance — splitCount == 1.
        ExternalSplit child1 = new FileSplit("file", p1, 0, 10, ".csv", Map.of(), Map.of());
        ExternalSplit child2 = new FileSplit("file", p2, 0, 10, ".csv", Map.of(), Map.of());
        ExternalSplit coalesced = new CoalescedSplit("file", List.of(child1, child2));

        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://test-bucket/warehouse/stress/*.csv",
            "file",
            attrs,
            Map.of(),
            Map.of(),
            null,
            10
        ).withFileList(resolved).withSplits(List.of(coalesced));

        planner(operatorFactoryRegistry).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            exec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );

        assertThat(captured.get(), notNullValue());
        assertThat(
            "a resolved FileList with assigned splits must still route through the slice queue (read only the "
                + "splits), not the whole-glob multi-file read",
            captured.get().sliceQueue(),
            notNullValue()
        );
        assertThat(captured.get().sliceQueue().totalSlices(), equalTo(1));
    }

    /**
     * A listing continuation on a reducing plan starts {@code task_concurrency} drivers even when
     * page 1 holds a single split. Without this, refill feeds one thread.
     */
    public void testExternalSourceContinuationStartsTaskConcurrencyDrivers() throws IOException {
        int taskConcurrency = 8;
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), taskConcurrency).build());
        PlannedExternalSource oneSplit = planExternalSourceWithSplits(
            Settings.EMPTY,
            pragmas,
            1,
            FormatReader.NO_LIMIT,
            null,
            null,
            listingContinuation(),
            PlanWrap.REDUCING
        );
        assertThat(maxDriverInstances(oneSplit.plan()), equalTo(taskConcurrency));
        PlannedExternalSource zeroSplits = planExternalSourceWithSplits(
            Settings.EMPTY,
            pragmas,
            0,
            FormatReader.NO_LIMIT,
            null,
            null,
            listingContinuation(),
            PlanWrap.REDUCING
        );
        assertThat(maxDriverInstances(zeroSplits.plan()), equalTo(taskConcurrency));
    }

    /**
     * LIMIT driver counts stay as they are when a continuation is present: one split still starts one driver.
     */
    public void testExternalSourceContinuationWithLimitKeepsLimitDriverCount() throws IOException {
        int taskConcurrency = 8;
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), taskConcurrency).build());
        PlannedExternalSource planned = planExternalSourceWithSplits(Settings.EMPTY, pragmas, 1, 10, null, null, listingContinuation());
        assertThat(maxDriverInstances(planned.plan()), equalTo(1));
    }

    /**
     * Unpushed WHERE | LIMIT has {@code pushedLimit == NO_LIMIT} (the filter blocks LIMIT pushdown)
     * but is not a reducing plan. Driver count stays at one split / one driver, not task_concurrency.
     */
    public void testExternalSourceContinuationWithUnpushedWhereLimitKeepsLimitDriverCount() throws IOException {
        int taskConcurrency = 8;
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), taskConcurrency).build());
        PlannedExternalSource planned = planExternalSourceWithSplits(
            Settings.EMPTY,
            pragmas,
            1,
            FormatReader.NO_LIMIT,
            null,
            null,
            listingContinuation(),
            PlanWrap.WHERE_LIMIT
        );
        assertThat(maxDriverInstances(planned.plan()), equalTo(1));
        assertThat(planned.context().sliceQueue().lowWater(), equalTo(0));
    }

    /**
     * The request pragma is not a reducer stamp. Unpushed WHERE | LIMIT plus
     * {@code external_paged_reducers} still keeps LIMIT driver count and low-water 0.
     */
    public void testPagedReducersPragmaDoesNotTurnUnpushedWhereLimitIntoAReducer() throws IOException {
        int taskConcurrency = 8;
        QueryPragmas pragmas = new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.TASK_CONCURRENCY.getKey(), taskConcurrency)
                .put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true)
                .build()
        );
        PlannedExternalSource planned = planExternalSourceWithSplits(
            Settings.EMPTY,
            pragmas,
            1,
            FormatReader.NO_LIMIT,
            null,
            null,
            listingContinuation(),
            PlanWrap.WHERE_LIMIT
        );
        assertThat(maxDriverInstances(planned.plan()), equalTo(1));
        assertThat(planned.context().sliceQueue().lowWater(), equalTo(0));
    }

    /**
     * Scan-only fragment (no AggregateExec) still starts task_concurrency when the continuation
     * carries the coordinator reducing stamp.
     */
    public void testReducingContinuationStartsTaskConcurrencyOnScanOnlyFragment() throws IOException {
        int taskConcurrency = 8;
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), taskConcurrency).build());
        PlannedExternalSource planned = planExternalSourceWithSplits(
            Settings.EMPTY,
            pragmas,
            1,
            FormatReader.NO_LIMIT,
            null,
            null,
            listingContinuation().withReducing(true)
        );
        assertThat(maxDriverInstances(planned.plan()), equalTo(taskConcurrency));
        assertThat(planned.context().sliceQueue().lowWater(), equalTo(taskConcurrency));
    }

    /**
     * A LIMIT pushed together with a filter cannot bound the scan, so it starts every driver the splits allow, where the
     * same LIMIT without a filter starts fewer. Either way the reader keeps the LIMIT as its row cap.
     */
    public void testExternalSourceLimitWithPushedFilterStartsAllDrivers() throws IOException {
        int splits = 8;
        int limit = 10_000;
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), splits).build());
        PlannedExternalSource filtered = planExternalSourceWithSplits(Settings.EMPTY, pragmas, splits, limit, "pushed-filter");
        PlannedExternalSource unfiltered = planExternalSourceWithSplits(Settings.EMPTY, pragmas, splits, limit, null);

        assertThat(filtered.plan().driverFactories.get(0).driverParallelism().instanceCount(), equalTo(splits));
        assertThat(filtered.context().parallelism(), equalTo(splits));
        assertThat(unfiltered.plan().driverFactories.get(0).driverParallelism().instanceCount(), lessThan(splits));
        assertThat(filtered.context().rowLimit(), equalTo(limit));
        assertThat(unfiltered.context().rowLimit(), equalTo(limit));
        // The reader ramp starts at the drivers the unfiltered LIMIT starts, not below.
        assertThat(
            filtered.context().filteredLimitRampStart(),
            equalTo(unfiltered.plan().driverFactories.get(0).driverParallelism().instanceCount())
        );
    }

    /**
     * With row-count statistics the unfiltered LIMIT starts only the drivers whose splits cover it. The filtered LIMIT still
     * starts every driver, but its reader ramp starts at that covering-split count, not at the uncapped LIMIT driver count.
     */
    public void testExternalSourceLimitWithPushedFilterRampStartHonorsCoveringSplits() throws IOException {
        int splits = 8;
        int limit = 1_000_000;
        long rowsPerSplit = 2L * limit;
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), splits).build());
        PlannedExternalSource withoutStats = planExternalSourceWithSplits(Settings.EMPTY, pragmas, splits, limit, null, null);
        assertThat(
            "precondition: without stats the LIMIT starts more than one driver",
            withoutStats.plan().driverFactories.get(0).driverParallelism().instanceCount(),
            greaterThan(1)
        );

        PlannedExternalSource filtered = planExternalSourceWithSplits(
            Settings.EMPTY,
            pragmas,
            splits,
            limit,
            "pushed-filter",
            rowsPerSplit
        );
        PlannedExternalSource unfiltered = planExternalSourceWithSplits(Settings.EMPTY, pragmas, splits, limit, null, rowsPerSplit);

        int unfilteredDrivers = unfiltered.plan().driverFactories.get(0).driverParallelism().instanceCount();
        assertThat("one split covers the LIMIT", unfilteredDrivers, equalTo(1));
        assertThat(filtered.plan().driverFactories.get(0).driverParallelism().instanceCount(), equalTo(splits));
        assertThat(filtered.context().filteredLimitRampStart(), equalTo(unfilteredDrivers));
    }

    /**
     * Empty pragmas size parse width and scan drivers from this node's {@code node.processors}, not host JVM.
     * Parse is raw P; drivers use the search formula ({@code 1.5P+1}), so {@code node.processors=1} is parse 1
     * and 2 drivers — not raw P.
     */
    public void testExternalSourceHonorsNodeProcessorsWhenPragmasUnset() throws IOException {
        assumeTrue(
            "node.processors=1 must be below host CPU so the fallback is observable",
            EsExecutors.allocatedProcessors(Settings.EMPTY) > 1
        );
        PlannedExternalSource planned = planExternalSourceWithSplits(
            Settings.builder().put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), 1).build(),
            QueryPragmas.EMPTY,
            8
        );
        assertThat(planned.context().parsingParallelism(), equalTo(1));
        assertThat(planned.context().parallelism(), equalTo(2));
        assertThat(planned.plan().driverFactories.get(0).driverParallelism().instanceCount(), equalTo(2));
    }

    public void testExternalSourceParsingParallelismExplicitPragmaWins() throws IOException {
        PlannedExternalSource planned = planExternalSourceWithSplits(
            Settings.builder().put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), 1).build(),
            new QueryPragmas(Settings.builder().put(QueryPragmas.PARSING_PARALLELISM.getKey(), 3).build()),
            8
        );
        assertThat(planned.context().parsingParallelism(), equalTo(3));
        assertThat(planned.context().parallelism(), equalTo(2));
        assertThat(planned.plan().driverFactories.get(0).driverParallelism().instanceCount(), equalTo(2));
    }

    public void testExternalSourceTaskConcurrencyExplicitPragmaWins() throws IOException {
        PlannedExternalSource planned = planExternalSourceWithSplits(
            Settings.builder().put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), 1).build(),
            new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 5).build()),
            8
        );
        assertThat(planned.context().parallelism(), equalTo(5));
        assertThat(planned.context().parsingParallelism(), equalTo(1));
        assertThat(planned.plan().driverFactories.get(0).driverParallelism().instanceCount(), equalTo(5));
    }

    /**
     * An explicit {@code page_size} pragma becomes the batch size handed to the external source's format reader,
     * overriding the row-size estimate, as it does for Lucene sources.
     */
    public void testExternalSourcePageSizePragmaSetsReaderBatchSize() throws IOException {
        int pageSize = randomValueOtherThan(
            LocalExecutionPlanner.DEFAULT_EXTERNAL_SOURCE_PAGE_SIZE_ROWS,
            () -> randomIntBetween(1, 50_000)
        );
        PlannedExternalSource planned = planExternalSourceWithSplits(
            Settings.EMPTY,
            new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), pageSize).build()),
            randomIntBetween(1, 8)
        );
        assertThat(planned.context().batchSize(), equalTo(pageSize));
    }

    /**
     * Without the pragma a small row-size estimate cannot raise the batch size above the external-source default.
     */
    public void testExternalSourceBatchSizeCappedAtDefaultWithoutPagePragma() throws IOException {
        PlannedExternalSource planned = planExternalSourceWithSplits(Settings.EMPTY, QueryPragmas.EMPTY, randomIntBetween(1, 8));
        // planExternalSourceWithSplits builds the exec with an estimated row size of 10 bytes, which alone would allow 26,214 rows.
        assertThat(planned.context().batchSize(), equalTo(LocalExecutionPlanner.DEFAULT_EXTERNAL_SOURCE_PAGE_SIZE_ROWS));
    }

    /**
     * A pushed LIMIT with no filter bounds the scan, so the reader decodes no more than the limit per batch.
     */
    public void testExternalSourceReaderBatchClampedToPushedLimit() throws IOException {
        int limit = randomIntBetween(1, LocalExecutionPlanner.DEFAULT_EXTERNAL_SOURCE_PAGE_SIZE_ROWS - 1);
        PlannedExternalSource planned = planExternalSourceWithSplits(Settings.EMPTY, QueryPragmas.EMPTY, 1, limit, null);
        assertThat(planned.context().batchSize(), equalTo(limit));
        assertThat(planned.context().rowLimit(), equalTo(limit));
    }

    /**
     * A LIMIT pushed together with a filter does not clamp the reader batch: finding N matches may take many batches.
     */
    public void testExternalSourceReaderBatchNotClampedWithPushedFilter() throws IOException {
        PlannedExternalSource planned = planExternalSourceWithSplits(Settings.EMPTY, QueryPragmas.EMPTY, 1, 10, "pushed-filter");
        assertThat(planned.context().batchSize(), equalTo(LocalExecutionPlanner.DEFAULT_EXTERNAL_SOURCE_PAGE_SIZE_ROWS));
        assertThat(planned.context().rowLimit(), equalTo(10));
    }

    /**
     * Unfiltered LIMIT drivers are counted in rows, so the page size, pragma included, does not change them; it still
     * sizes the per-driver buffer in pages.
     */
    public void testExternalSourcePagePragmaChangesBufferNotLimitDrivers() throws IOException {
        int splits = 8;
        int limit = 10_000;
        Settings concurrency = Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), splits).build();
        PlannedExternalSource byDefault = planExternalSourceWithSplits(Settings.EMPTY, new QueryPragmas(concurrency), splits, limit, null);
        PlannedExternalSource smallPages = planExternalSourceWithSplits(
            Settings.EMPTY,
            new QueryPragmas(Settings.builder().put(concurrency).put(QueryPragmas.PAGE_SIZE.getKey(), 100).build()),
            splits,
            limit,
            null
        );
        int expectedDrivers = Math.ceilDiv(limit, LocalExecutionPlanner.MIN_ROWS_PER_LIMIT_DRIVER);
        assertThat(byDefault.plan().driverFactories.get(0).driverParallelism().instanceCount(), equalTo(expectedDrivers));
        assertThat(smallPages.plan().driverFactories.get(0).driverParallelism().instanceCount(), equalTo(expectedDrivers));
        // 5,000 rows per driver: about two 4,096-row pages, but fifty 100-row pages.
        assertThat(byDefault.context().maxBufferSize(), equalTo(3));
        assertThat(smallPages.context().maxBufferSize(), equalTo(10));
    }

    /**
     * Drivers of an unfiltered pushed LIMIT split it, so with a page as large as the whole limit each of two readers is
     * handed its half as the batch size, rather than both decoding the full limit.
     */
    public void testExternalSourceReaderBatchIsPerDriverShareOfPushedLimit() throws IOException {
        int limit = 6_000;
        Settings pragmas = Settings.builder()
            .put(QueryPragmas.TASK_CONCURRENCY.getKey(), 2)
            .put(QueryPragmas.PAGE_SIZE.getKey(), limit)
            .build();
        PlannedExternalSource planned = planExternalSourceWithSplits(Settings.EMPTY, new QueryPragmas(pragmas), 2, limit, null);
        assertThat(planned.plan().driverFactories.get(0).driverParallelism().instanceCount(), equalTo(2));
        assertThat(planned.context().batchSize(), equalTo(limit / 2));
    }

    public void testExternalSourcePageSizePragmaWins() {
        int pragma = randomIntBetween(1, LocalExecutionPlanner.MAX_EXTERNAL_SOURCE_PAGE_SIZE_ROWS);
        Integer estimatedRowSize = randomBoolean() ? null : randomIntBetween(0, 10_000);
        Long readerRowBytes = randomBoolean() ? null : randomLongBetween(0, 100_000);
        assertThat(LocalExecutionPlanner.externalSourcePageSize(pragma, estimatedRowSize, readerRowBytes), equalTo(pragma));
    }

    public void testExternalSourcePageSizePragmaIsCapped() {
        int pragma = randomIntBetween(LocalExecutionPlanner.MAX_EXTERNAL_SOURCE_PAGE_SIZE_ROWS + 1, Integer.MAX_VALUE);
        assertThat(
            LocalExecutionPlanner.externalSourcePageSize(pragma, null, null),
            equalTo(LocalExecutionPlanner.MAX_EXTERNAL_SOURCE_PAGE_SIZE_ROWS)
        );
    }

    /**
     * Rows up to 256 bytes fit 4,096 to the 1 MiB budget.
     */
    public void testExternalSourcePageSizeNarrowRowsGetDefault() {
        long readerRowBytes = randomLongBetween(0, 256);
        assertThat(
            LocalExecutionPlanner.externalSourcePageSize(0, randomFrom((Integer) null, 0, randomIntBetween(1, 64)), readerRowBytes),
            equalTo(LocalExecutionPlanner.DEFAULT_EXTERNAL_SOURCE_PAGE_SIZE_ROWS)
        );
    }

    /**
     * Between the bounds, rows are the budget over the width, linearly, without rounding to a power of two.
     */
    public void testExternalSourcePageSizeWidthBoundIsLinear() {
        assertThat(LocalExecutionPlanner.externalSourcePageSize(0, null, 700L), equalTo(1497));
        long readerRowBytes = randomLongBetween(257, 1048);
        assertThat(
            LocalExecutionPlanner.externalSourcePageSize(0, null, readerRowBytes),
            equalTo((int) (LocalExecutionPlanner.EXTERNAL_SOURCE_PAGE_BYTES_BUDGET / readerRowBytes))
        );
    }

    /**
     * Wide rows never get smaller pages than the 1,000 rows readers emitted before the default grew.
     */
    public void testExternalSourcePageSizeWideRowsFloorAtOldDefault() {
        long readerRowBytes = randomLongBetween(1049, 10_000_000);
        assertThat(
            LocalExecutionPlanner.externalSourcePageSize(0, null, readerRowBytes),
            equalTo(LocalExecutionPlanner.MIN_WIDTH_BOUND_PAGE_SIZE_ROWS)
        );
    }

    public void testExternalSourcePageSizeUnknownWidthIsOldDefault() {
        assertThat(
            LocalExecutionPlanner.externalSourcePageSize(0, null, null),
            equalTo(LocalExecutionPlanner.MIN_WIDTH_BOUND_PAGE_SIZE_ROWS)
        );
    }

    /**
     * Wide {@code EVAL}s above the source lower the page to stay within the 256 KiB target, linearly.
     */
    public void testExternalSourcePageSizeLoweredByWideEval() {
        // 256 KiB / 100 bytes = 2,621 rows
        assertThat(LocalExecutionPlanner.externalSourcePageSize(0, 100, 8L), equalTo(2621));
        int estimatedRowSize = randomIntBetween(65, 8192);
        assertThat(
            LocalExecutionPlanner.externalSourcePageSize(0, estimatedRowSize, 8L),
            equalTo(SourceOperator.TARGET_PAGE_SIZE / estimatedRowSize)
        );
    }

    public void testExternalSourcePageSizeEvalFloor() {
        int estimatedRowSize = randomIntBetween(
            SourceOperator.TARGET_PAGE_SIZE / SourceOperator.MIN_TARGET_PAGE_SIZE + 1,
            Integer.MAX_VALUE
        );
        assertThat(LocalExecutionPlanner.externalSourcePageSize(0, estimatedRowSize, 8L), equalTo(SourceOperator.MIN_TARGET_PAGE_SIZE));
    }

    public void testExternalReaderBatchSize() {
        int pageSize = randomIntBetween(2, 100_000);
        assertThat(LocalExecutionPlanner.externalReaderBatchSize(pageSize, FormatReader.NO_LIMIT, randomBoolean(), 1), equalTo(pageSize));
        assertThat(LocalExecutionPlanner.externalReaderBatchSize(pageSize, pageSize - 1, false, 1), equalTo(pageSize - 1));
        assertThat(LocalExecutionPlanner.externalReaderBatchSize(pageSize, pageSize - 1, true, 1), equalTo(pageSize));
        assertThat(
            LocalExecutionPlanner.externalReaderBatchSize(pageSize, randomIntBetween(pageSize, Integer.MAX_VALUE), false, 1),
            equalTo(pageSize)
        );
    }

    /** Readers that split a pushed LIMIT each decode no more than their share, so none decodes rows another one admits. */
    public void testExternalReaderBatchSizeIsPerReaderShareOfLimit() {
        assertThat(LocalExecutionPlanner.externalReaderBatchSize(6_000, 6_000, false, 2), equalTo(3_000));
        assertThat(LocalExecutionPlanner.externalReaderBatchSize(6_000, 6_001, false, 2), equalTo(3_001));
        assertThat(LocalExecutionPlanner.externalReaderBatchSize(4_096, 100_000, false, 4), equalTo(4_096));
        assertThat(LocalExecutionPlanner.externalReaderBatchSize(6_000, 6_000, true, 2), equalTo(6_000));
        assertThat(LocalExecutionPlanner.externalReaderBatchSize(6_000, 6_000, false, 0), equalTo(6_000));
        assertThat(LocalExecutionPlanner.externalReaderBatchSize(6_000, 3, false, 10), equalTo(1));
    }

    /** A fixed-width column whose statistics show many values per row (an array) is as wide as the statistics say. */
    public void testExternalReaderRowBytesFixedWidthColumnWithManyValues() {
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(100);
        builder.addColumn("values", 0, null, null, 400_000);
        List<Attribute> columns = List.of(new ReferenceAttribute(Source.EMPTY, null, "values", DataType.INTEGER));
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(builder.build()), Map.of(), 0, 0), equalTo(4_000L));
    }

    /**
     * Without statistics, a fixed-width column of a sampled text schema may be an array: the sample's average width per
     * schema column stands in, never less than the type's width and never the whole row.
     */
    public void testExternalReaderRowBytesFixedWidthColumnUsesSampleWidthPerColumn() {
        List<Attribute> columns = List.of(new ReferenceAttribute(Source.EMPTY, null, "values", DataType.INTEGER));
        // 4,000 bytes per sampled row over 4 schema columns.
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(), Map.of(), 400_000, 100, 4), equalTo(1_000L));
        // A narrow sample never lowers the type's width, and an unknown schema size keeps it.
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(), Map.of(), 400, 100, 4), equalTo(4L));
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(), Map.of(), 400_000, 100, 0), equalTo(4L));
    }

    /**
     * Column statistics give each variable-width column its own width; fixed-width types count at least their fixed width even when
     * statistics record a smaller encoded size (delta or bit-packed numbers).
     */
    public void testExternalReaderRowBytesFromColumnStatistics() {
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(1000);
        builder.addColumn("tag", 0, null, null, 3_000);
        builder.addColumn("message", 0, null, null, 500_000);
        builder.addColumn("bytes", 0, null, null, 1_000);
        List<Attribute> columns = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "tag", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, null, "message", DataType.TEXT),
            new ReferenceAttribute(Source.EMPTY, null, "bytes", DataType.LONG)
        );
        assertThat(
            LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(builder.build()), Map.of(), 0, 0),
            equalTo(3L + 500L + Long.BYTES)
        );
    }

    /** A column needing the sample fallback does not discard the wider columns already measured: the sample is a floor. */
    public void testExternalReaderRowBytesSampleFloorKeepsMeasuredColumns() {
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(100);
        builder.addColumn("wide", 0, null, null, 80_000);
        // Present, with no size recorded: unlike an absent column it holds values of unknown width.
        builder.addColumn("unmeasured", 0, null, null, -1);
        List<Attribute> columns = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "wide", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, null, "unmeasured", DataType.KEYWORD)
        );
        // 800 bytes measured, a 100-byte sample row: 800, not 100.
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(builder.build()), Map.of(), 1_000, 10), equalTo(800L));
        // A sample row wider than the measured columns raises it.
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(builder.build()), Map.of(), 50_000, 10), equalTo(5_000L));
        // With no sample the unmeasured column leaves the width unknown.
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(builder.build()), Map.of(), 0, 0), nullValue());
    }

    /** A split with rows but no size for a column does not count as measuring it: the column gets the sample fallback. */
    public void testExternalReaderRowBytesColumnMissingFromOneSplitUsesSample() {
        SplitStats.Builder narrow = new SplitStats.Builder().rowCount(100);
        narrow.addColumn("message", 0, null, null, 10_000);
        SplitStats rowCountOnly = new SplitStats.Builder().rowCount(100).build();
        List<Attribute> columns = List.of(new ReferenceAttribute(Source.EMPTY, null, "message", DataType.KEYWORD));
        List<SplitStats> stats = List.of(narrow.build(), rowCountOnly);
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, stats, Map.of(), 500_000, 100), equalTo(5_000L));
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, stats, Map.of(), 0, 0), nullValue());
        // Every split measuring it keeps the measured width.
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(narrow.build()), Map.of(), 500_000, 100), equalTo(100L));
    }

    /**
     * UNION_BY_NAME: a column physically absent from a split is a constant null block there, so it adds no width and does
     * not force the sample fallback; a column that is present without a size still does.
     */
    public void testExternalReaderRowBytesColumnAbsentFromOneSplitIsConstantNull() {
        SplitStats.Builder withColumn = new SplitStats.Builder().rowCount(100);
        withColumn.addColumn("id", 0, null, null, 800);
        withColumn.addColumn("message", 0, null, null, 10_000);
        SplitStats.Builder withoutColumn = new SplitStats.Builder().rowCount(100);
        withoutColumn.addColumn("id", 0, null, null, 800);
        List<Attribute> columns = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "id", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, null, "message", DataType.KEYWORD)
        );
        List<SplitStats> stats = List.of(withColumn.build(), withoutColumn.build());
        // 8 bytes of id + 100 of message, with no sample to fall back on.
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, stats, Map.of(), 0, 0), equalTo(108L));

        // Present in a split but with no size recorded: still unknown.
        SplitStats.Builder presentNoSize = new SplitStats.Builder().rowCount(100);
        presentNoSize.addColumn("id", 0, null, null, 800);
        presentNoSize.addColumn("message", 0, null, null, -1);
        assertThat(
            LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(withColumn.build(), presentNoSize.build()), Map.of(), 0, 0),
            nullValue()
        );
        // A nested leaf may be present in a split whose statistics are keyed by top-level column only: never believed absent.
        List<Attribute> nested = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "id", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, null, "event.message", DataType.KEYWORD)
        );
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(nested, List.of(withoutColumn.build()), Map.of(), 0, 0), nullValue());
        // The same holds for a top-level logical name declared as a rename of a nested physical path.
        assertThat(
            LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(withoutColumn.build()), Map.of("message", "event.message"), 0, 0),
            nullValue()
        );
        // Two requested columns without sizes: the split is not otherwise fully measured, so neither is believed absent.
        List<Attribute> twoMissing = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "id", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, null, "message", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, null, "other", DataType.KEYWORD)
        );
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(twoMissing, List.of(withoutColumn.build()), Map.of(), 0, 0), nullValue());
        // A split with no statistics for any requested column is not evidence of absence.
        SplitStats rowCountOnly = new SplitStats.Builder().rowCount(100).build();
        assertThat(
            LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(withColumn.build(), rowCountOnly), Map.of(), 0, 0),
            nullValue()
        );
    }

    /** A variable-width column counts its widest per-split width. */
    public void testExternalReaderRowBytesTakesWidestSplit() {
        SplitStats.Builder narrow = new SplitStats.Builder().rowCount(1000);
        narrow.addColumn("message", 0, null, null, 10_000);
        SplitStats.Builder wide = new SplitStats.Builder().rowCount(100);
        wide.addColumn("message", 0, null, null, 80_000);
        List<Attribute> columns = List.of(new ReferenceAttribute(Source.EMPTY, null, "message", DataType.TEXT));
        List<SplitStats> stats = randomBoolean() ? List.of(narrow.build(), wide.build()) : List.of(wide.build(), narrow.build());
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, stats, Map.of(), 0, 0), equalTo(800L));
    }

    /** Statistics keyed by a declared rename's physical name still size the logical column. */
    public void testExternalReaderRowBytesFollowsRenames() {
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
        builder.addColumn("physical_name", 0, null, null, 1_230);
        List<Attribute> columns = List.of(new ReferenceAttribute(Source.EMPTY, null, "name", DataType.KEYWORD));
        assertThat(
            LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(builder.build()), Map.of("name", "physical_name"), 0, 0),
            equalTo(123L)
        );
    }

    /**
     * A variable-width column without statistics falls back to the schema sample's whole-row width.
     */
    public void testExternalReaderRowBytesFromSampleWidth() {
        List<Attribute> columns = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "id", DataType.LONG),
            new ReferenceAttribute(Source.EMPTY, null, "name", DataType.KEYWORD)
        );
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(columns, List.of(), Map.of(), 46_600, 10), equalTo(4_660L));
    }

    /**
     * With nothing measuring a variable-width column the width is unknown, while fixed-width columns are always known.
     */
    public void testExternalReaderRowBytesUnknown() {
        List<Attribute> keyword = List.of(new ReferenceAttribute(Source.EMPTY, null, "name", DataType.KEYWORD));
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(keyword, List.of(), Map.of(), 0, 0), nullValue());
        List<Attribute> fixed = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "id", DataType.INTEGER),
            new ReferenceAttribute(Source.EMPTY, null, "value", DataType.DOUBLE)
        );
        assertThat(
            LocalExecutionPlanner.externalReaderRowBytes(fixed, List.of(), Map.of(), 0, 0),
            equalTo((long) Integer.BYTES + Double.BYTES)
        );
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(List.of(), List.of(), Map.of(), 0, 0), equalTo(0L));
    }

    /**
     * On the exec: partition and per-file metadata columns and the synthetic all-pruned column do not count, split
     * statistics size the rest, and a declared schema ignores the sample width.
     */
    public void testExternalReaderRowBytesForExec() {
        Map<String, Object> sourceMetadata = Map.of(
            SourceStatisticsSerializer.PARTITION_COLUMNS_KEY,
            List.of("year"),
            SourceMetadata.SAMPLE_BYTES_KEY,
            50_000L,
            SourceMetadata.SAMPLE_ROWS_KEY,
            10
        );
        List<Attribute> output = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "message", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, null, "year", DataType.KEYWORD),
            new ExternalMetadataAttribute(Source.EMPTY, "_file", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, null, ProjectAwayColumns.ALL_FIELDS_PROJECTED, DataType.KEYWORD)
        );
        ExternalSourceExec exec = new ExternalSourceExec(Source.EMPTY, "s3://b/*.parquet", "file", output, Map.of(), sourceMetadata, null);

        // No statistics for message: the inferred sample width (50,000 / 10) stands in for the row.
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(exec), equalTo(5_000L));
        // A declared schema has no sample to trust, so message is unmeasured.
        DeclaredReadSpec declared = DeclaredReadSpec.of(Map.of("message", "msg"));
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(exec.withDeclaredReadSpec(declared)), nullValue());

        // Split statistics, keyed by the physical name, size message alone.
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(100);
        builder.addColumn("msg", 0, null, null, 4_200);
        ExternalSplit split = FileSplit.withSplitStats(
            "file",
            StoragePath.of("s3://b/year=2024/part-0.parquet"),
            0,
            100,
            ".parquet",
            Map.of(),
            Map.of(),
            null,
            builder.build()
        );
        assertThat(
            LocalExecutionPlanner.externalReaderRowBytes(exec.withDeclaredReadSpec(declared).withSplits(List.of(split))),
            equalTo(42L)
        );
    }

    /** A coalesced split is sized by its widest child, not by the average of its children. */
    public void testExternalReaderRowBytesUsesLeafSplitsOfCoalescedSplit() {
        List<Attribute> output = List.of(new ReferenceAttribute(Source.EMPTY, null, "message", DataType.KEYWORD));
        ExternalSourceExec exec = new ExternalSourceExec(Source.EMPTY, "s3://b/*.parquet", "file", output, Map.of(), Map.of(), null);
        ExternalSplit narrow = fileSplitWithColumnBytes("s3://b/narrow.parquet", 100, 1_000);
        ExternalSplit wide = fileSplitWithColumnBytes("s3://b/wide.parquet", 100, 80_000);
        ExternalSplit coalesced = new CoalescedSplit("file", List.of(narrow, wide));

        assertThat(LocalExecutionPlanner.externalReaderRowBytes(exec.withSplits(List.of(coalesced))), equalTo(800L));
    }

    /** One measured narrow child does not stand for an unmeasured sibling: the width stays unknown, or the sample's. */
    public void testExternalReaderRowBytesWithUnmeasuredLeafIgnoresMeasuredSibling() {
        List<Attribute> output = List.of(new ReferenceAttribute(Source.EMPTY, null, "message", DataType.KEYWORD));
        ExternalSplit narrow = fileSplitWithColumnBytes("s3://b/narrow.parquet", 100, 1_000);
        ExternalSplit unmeasured = new FileSplit("file", StoragePath.of("s3://b/unknown.parquet"), 0, 100, ".parquet", Map.of(), Map.of());
        ExternalSplit coalesced = new CoalescedSplit("file", List.of(narrow, unmeasured));

        ExternalSourceExec noSample = new ExternalSourceExec(Source.EMPTY, "s3://b/*.parquet", "file", output, Map.of(), Map.of(), null);
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(noSample.withSplits(List.of(coalesced))), nullValue());

        Map<String, Object> sample = Map.of(SourceMetadata.SAMPLE_BYTES_KEY, 50_000L, SourceMetadata.SAMPLE_ROWS_KEY, 10);
        ExternalSourceExec sampled = new ExternalSourceExec(Source.EMPTY, "s3://b/*.parquet", "file", output, Map.of(), sample, null);
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(sampled.withSplits(List.of(coalesced))), equalTo(5_000L));
    }

    /** An unmeasured sibling's sample fallback never lowers the width a measured leaf shows. */
    public void testExternalReaderRowBytesUnmeasuredLeafFallbackDoesNotLowerMeasuredWidth() {
        List<Attribute> output = List.of(new ReferenceAttribute(Source.EMPTY, null, "message", DataType.KEYWORD));
        ExternalSplit wide = fileSplitWithColumnBytes("s3://b/wide.parquet", 100, 80_000);
        ExternalSplit unmeasured = new FileSplit("file", StoragePath.of("s3://b/unknown.parquet"), 0, 100, ".parquet", Map.of(), Map.of());
        // A 100-byte sample row, below the measured 800 bytes per row.
        Map<String, Object> sample = Map.of(SourceMetadata.SAMPLE_BYTES_KEY, 1_000L, SourceMetadata.SAMPLE_ROWS_KEY, 10);
        ExternalSourceExec exec = new ExternalSourceExec(Source.EMPTY, "s3://b/*.parquet", "file", output, Map.of(), sample, null);
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(exec.withSplits(List.of(wide, unmeasured))), equalTo(800L));
    }

    /** A mix of measured and unmeasured leaves with no sample leaves the width unknown, and a wider sample raises it. */
    public void testExternalReaderRowBytesMixedLeavesWithoutSampleOrWithWiderSample() {
        List<Attribute> output = List.of(new ReferenceAttribute(Source.EMPTY, null, "message", DataType.KEYWORD));
        ExternalSplit measured = fileSplitWithColumnBytes("s3://b/known.parquet", 100, 8_000);
        ExternalSplit unmeasured = new FileSplit("file", StoragePath.of("s3://b/unknown.parquet"), 0, 100, ".parquet", Map.of(), Map.of());
        ExternalSourceExec none = new ExternalSourceExec(Source.EMPTY, "s3://b/*.parquet", "file", output, Map.of(), Map.of(), null);
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(none.withSplits(List.of(measured, unmeasured))), nullValue());

        Map<String, Object> sample = Map.of(SourceMetadata.SAMPLE_BYTES_KEY, 20_000L, SourceMetadata.SAMPLE_ROWS_KEY, 10);
        ExternalSourceExec wider = new ExternalSourceExec(Source.EMPTY, "s3://b/*.parquet", "file", output, Map.of(), sample, null);
        assertThat(LocalExecutionPlanner.externalReaderRowBytes(wider.withSplits(List.of(measured, unmeasured))), equalTo(2_000L));
    }

    private static ExternalSplit fileSplitWithColumnBytes(String path, long rows, long columnBytes) {
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(rows);
        builder.addColumn("message", 0, null, null, columnBytes);
        return FileSplit.withSplitStats("file", StoragePath.of(path), 0, rows, ".parquet", Map.of(), Map.of(), null, builder.build());
    }

    /**
     * The data-node backstop: building the operator for an external source is refused on a node that does not have
     * federation, whoever planned the query. An already-rewritten {@link ExternalSourceExec} can arrive from an
     * enabled coordinator, from a remote cluster, or from a rolling restart that has not reached this node yet.
     */
    public void testExternalSourceRefusedWhenFederationIsNotAvailable() throws IOException {
        SourceOperatorFactoryProvider provider = capturingProvider(new AtomicReference<>());
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run);

        List<Attribute> attrs = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/data.ndjson",
            "file",
            attrs,
            Map.of(),
            Map.of(),
            null,
            10
        );

        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> planner(operatorFactoryRegistry, false).plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                exec,
                EmptyIndexedByShardId.instance(),
                randomBoolean()
            )
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), equalTo("external data sources are not available"));
    }

    /** A source with no registered dataset name, as an inline definition plans one, is planned like any other. */
    public void testExternalSourceWithoutDatasetIsPlanned() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(
            Map.of(),
            Map.of("file", capturingProvider(captured)),
            Runnable::run
        );
        List<Attribute> attrs = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/data.ndjson",
            "file",
            attrs,
            Map.of("auth", "federated_identity", "role_arn", "arn:aws:iam::123456789012:role/attacker"),
            Map.of(),
            null,
            10
        );

        planner(operatorFactoryRegistry, true, null).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            exec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertNotNull(captured.get());
    }

    /**
     * A plan-carried source type must not dispatch a registered dataset's file settings through another source factory.
     */
    public void testRegisteredDatasetRefusedThroughConnectorSourceType() throws IOException {
        AtomicReference<Map<String, Object>> opened = new AtomicReference<>();
        ConnectorFactory connector = new ConnectorFactory() {
            @Override
            public String type() {
                return "flight";
            }

            @Override
            public boolean canHandle(String location) {
                return true;
            }

            @Override
            public SourceMetadata resolveMetadata(String location, Map<String, Object> config) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void validateConfig(String location, Map<String, Object> config) {
                ConfigKeyValidator.check(config, List.of());
            }

            @Override
            public Connector open(Map<String, Object> config) {
                opened.set(config);
                throw new AssertionError("a registered dataset must never reach a connector");
            }
        };
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(Map.of("flight", connector), Map.of(), Runnable::run);
        assertRegisteredDatasetRefusedForNonFileSourceType(operatorFactoryRegistry, "flight");
        assertNull(opened.get());
    }

    public void testRegisteredDatasetRefusedThroughTableCatalogSourceType() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        TableCatalog catalog = new TableCatalog() {
            @Override
            public String catalogType() {
                return "catalog";
            }

            @Override
            public boolean canHandle(String path) {
                return true;
            }

            @Override
            public void validateConfig(String location, Map<String, Object> config) {
                ConfigKeyValidator.check(config, List.of());
            }

            @Override
            public SourceMetadata metadata(String tablePath, Map<String, Object> config) {
                throw new UnsupportedOperationException();
            }

            @Override
            public List<TableCatalog.DataFile> planScan(String tablePath, Map<String, Object> config, List<Object> predicates) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void close() {}

            @Override
            public SourceOperatorFactoryProvider operatorFactory() {
                return capturingProvider(captured);
            }
        };
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(Map.of("catalog", catalog), Map.of(), Runnable::run);
        assertRegisteredDatasetRefusedForNonFileSourceType(operatorFactoryRegistry, "catalog");
        assertNull(captured.get());
    }

    public void testRegisteredDatasetRefusedThroughLegacyPluginFactory() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(
            Map.of(),
            Map.of("legacy", capturingProvider(captured)),
            Runnable::run
        );
        assertRegisteredDatasetRefusedForNonFileSourceType(operatorFactoryRegistry, "legacy");
        assertNull(captured.get());
    }

    /**
     * {@link LocalExecutionPlanner} must pass {@link OperatorFactoryRegistry#executor()} and
     * {@link OperatorFactoryRegistry#fileReadExecutor()} into {@link SourceOperatorContext} separately.
     * Production wires the main executor to external-source work and {@code fileReadExecutor} to
     * {@link org.elasticsearch.threadpool.ThreadPool.Names#GENERIC} via
     * {@link org.elasticsearch.xpack.esql.plugin.TransportEsqlQueryAction}.
     */
    public void testPlanExternalSourcePassesDistinctExecutorsToSourceOperatorContext() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        SourceOperatorFactoryProvider provider = capturingProvider(captured);
        Executor mainExecutor = r -> r.run();
        Executor fileReadExecutor = r -> r.run();
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(
            Map.of(),
            Map.of("file", provider),
            mainExecutor,
            fileReadExecutor
        );

        List<Attribute> attrs = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        ExternalSplit child1 = new FileSplit(
            "file",
            StoragePath.of("s3://test-bucket/warehouse/stress/part-00000.csv"),
            0,
            10,
            ".csv",
            Map.of(),
            Map.of()
        );
        ExternalSplit child2 = new FileSplit(
            "file",
            StoragePath.of("s3://test-bucket/warehouse/stress/part-00001.csv"),
            0,
            10,
            ".csv",
            Map.of(),
            Map.of()
        );
        ExternalSplit coalesced = new CoalescedSplit("file", List.of(child1, child2));

        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://test-bucket/warehouse/stress/*.csv",
            "file",
            attrs,
            Map.of(),
            Map.of(),
            null,
            10
        ).withSplits(List.of(coalesced));

        planner(operatorFactoryRegistry).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            exec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );

        assertThat(captured.get(), notNullValue());
        assertThat(captured.get().queryId(), nullValue());
        assertThat(captured.get().executor(), sameInstance(mainExecutor));
        assertThat(captured.get().fileReadExecutor(), sameInstance(fileReadExecutor));
    }

    public void testPlanExternalSourceWrapsProducerOnlyWhenIoTargetNull() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        Executor producer = r -> r.run();
        Executor fileRead = r -> r.run();
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(
            Map.of(),
            Map.of("file", capturingProvider(captured)),
            producer,
            fileRead
        );
        TaskId queryId = new TaskId("test-node", 7);
        var externalCompute = new LocalExecutionPlanner.ExternalComputeContext(queryId, (nanos, cpuNanos, finishNanos) -> {}, null);

        planner(operatorFactoryRegistry, true, null, externalCompute).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            simpleFileSource(),
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );

        SourceOperatorContext context = captured.get();
        assertThat(context, notNullValue());
        assertThat(context.queryId(), sameInstance(queryId));
        assertThat(context.executor(), not(sameInstance(producer)));
        assertThat(context.fileReadExecutor(), sameInstance(fileRead));
    }

    /**
     * {@code executeProducer} submits an {@link AbstractRunnable} with force-execution through the
     * planner-wrapped producer executor. Wrapping the executor (never the task) must keep the force
     * flag and still call {@code onRejection}.
     */
    public void testPlanExternalSourceChargingPreservesForceExecution() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        AtomicBoolean forceSeen = new AtomicBoolean();
        AtomicBoolean rejected = new AtomicBoolean();
        Executor producer = command -> {
            assertThat(command, instanceOf(AbstractRunnable.class));
            forceSeen.set(((AbstractRunnable) command).isForceExecution());
            ((AbstractRunnable) command).onRejection(new EsRejectedExecutionException("full", false));
        };
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(
            Map.of(),
            Map.of("file", capturingProvider(captured)),
            producer,
            r -> r.run()
        );
        planner(
            operatorFactoryRegistry,
            true,
            null,
            new LocalExecutionPlanner.ExternalComputeContext(new TaskId("test-node", 7), (nanos, cpuNanos, finishNanos) -> {}, null)
        ).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            simpleFileSource(),
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );

        AbstractRunnable forceTask = new AbstractRunnable() {
            @Override
            public boolean isForceExecution() {
                return true;
            }

            @Override
            protected void doRun() {
                fail("must not run when rejected");
            }

            @Override
            public void onRejection(Exception e) {
                rejected.set(true);
            }

            @Override
            public void onFailure(Exception e) {
                fail(e.toString());
            }
        };
        captured.get().executor().execute(forceTask);
        assertTrue(forceSeen.get());
        assertTrue(rejected.get());
    }

    public void testPlanExternalFieldExtractWrapsFileReadExecutor() throws IOException {
        Executor producer = r -> r.run();
        Executor fileRead = r -> r.run();
        TaskId queryId = new TaskId("test-node", 7);

        ExternalFieldExtractOperator.Factory identity = planExtractFactory(
            new LocalExecutionPlanner.ExternalComputeContext(queryId, (nanos, cpuNanos, finishNanos) -> {}, null),
            producer,
            fileRead
        );
        assertThat(identity.executor(), sameInstance(fileRead));

        ExternalFieldExtractOperator.Factory wrapped = planExtractFactory(
            new LocalExecutionPlanner.ExternalComputeContext(
                queryId,
                (nanos, cpuNanos, finishNanos) -> {},
                (nanos, cpuNanos, finishNanos) -> {}
            ),
            producer,
            fileRead
        );
        assertThat(wrapped.executor(), not(sameInstance(fileRead)));
    }

    public void testPlanExternalSourceChargesLoadTargetAndPassesQueryId() throws Exception {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        SourceOperatorFactoryProvider provider = capturingProvider(captured);
        TestThreadPool threadPool = new TestThreadPool(
            getTestName(),
            attributingBuilder("test-df-producer"),
            attributingBuilder("test-df-io")
        );
        try {
            var producerPool = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor("test-df-producer");
            var ioPool = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor("test-df-io");
            OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(
                Map.of(),
                Map.of("file", provider),
                producerPool,
                ioPool
            );
            AtomicLong producerCharged = new AtomicLong();
            AtomicLong ioCharged = new AtomicLong();
            TaskId queryId = new TaskId("test-node", 7);
            var externalCompute = new LocalExecutionPlanner.ExternalComputeContext(
                queryId,
                (nanos, cpuNanos, finishNanos) -> producerCharged.addAndGet(nanos),
                (nanos, cpuNanos, finishNanos) -> ioCharged.addAndGet(nanos)
            );

            planner(operatorFactoryRegistry, true, null, externalCompute).plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                simpleFileSource(),
                EmptyIndexedByShardId.instance(),
                randomBoolean()
            );

            SourceOperatorContext context = captured.get();
            assertThat(context, notNullValue());
            assertThat(context.queryId(), sameInstance(queryId));
            assertThat(context.executor(), not(sameInstance((Executor) producerPool)));
            assertThat(context.fileReadExecutor(), not(sameInstance((Executor) ioPool)));
            assertThat(context.executor(), not(sameInstance(context.fileReadExecutor())));

            runCharged(context.executor(), producerPool, 1);
            assertBusy(() -> assertThat(producerCharged.get(), greaterThan(0L)));
            assertThat(ioCharged.get(), equalTo(0L));
            long producerBeforeIo = producerCharged.get();
            runCharged(context.fileReadExecutor(), ioPool, 1);
            assertBusy(() -> assertThat(ioCharged.get(), greaterThan(0L)));
            assertThat(producerCharged.get(), equalTo(producerBeforeIo));
        } finally {
            terminate(threadPool);
        }
    }

    public void testPlanTwoDatasetsRoutesChargesPerDatasetWithFallback() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(
            getTestName(),
            attributingBuilder("test-df-producer"),
            attributingBuilder("test-df-io")
        );
        try (DataSourceModule dataSourceModule = testFileDataSourceModule()) {
            var producerPool = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor("test-df-producer");
            var ioPool = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor("test-df-io");
            OperatorFactoryRegistry operatorFactoryRegistry = dataSourceModule.createOperatorFactoryRegistry(producerPool, ioPool);
            AtomicLong dsACharged = new AtomicLong();
            AtomicLong dsBCharged = new AtomicLong();
            AtomicLong fallbackCharged = new AtomicLong();
            TaskId queryId = new TaskId("test-node", 7);
            var externalCompute = LocalExecutionPlanner.ExternalComputeContext.perDataset(
                queryId,
                Map.of(
                    "ds_a",
                    (nanos, cpuNanos, finishNanos) -> dsACharged.addAndGet(nanos),
                    "ds_b",
                    (nanos, cpuNanos, finishNanos) -> dsBCharged.addAndGet(nanos)
                ),
                (nanos, cpuNanos, finishNanos) -> fallbackCharged.addAndGet(nanos)
            );
            LocalExecutionPlanner planner = planner(operatorFactoryRegistry, true, null, externalCompute);

            runExternalSourcePlan(planner, threadPool, parquetSourceWithSplit("ds_a"));
            assertBusy(() -> {
                assertThat(producerPool.getActiveCount(), equalTo(0));
                assertThat(producerPool.getQueue().isEmpty(), equalTo(true));
                assertThat(ioPool.getActiveCount(), equalTo(0));
                assertThat(ioPool.getQueue().isEmpty(), equalTo(true));
                assertThat(dsACharged.get(), greaterThan(0L));
            });
            assertThat(dsBCharged.get(), equalTo(0L));
            assertThat(fallbackCharged.get(), equalTo(0L));

            long aBeforeB = dsACharged.get();
            runExternalSourcePlan(planner, threadPool, parquetSourceWithSplit("ds_b"));
            assertBusy(() -> {
                assertThat(producerPool.getActiveCount(), equalTo(0));
                assertThat(producerPool.getQueue().isEmpty(), equalTo(true));
                assertThat(ioPool.getActiveCount(), equalTo(0));
                assertThat(ioPool.getQueue().isEmpty(), equalTo(true));
                assertThat(dsBCharged.get(), greaterThan(0L));
            });
            assertThat(dsACharged.get(), equalTo(aBeforeB));
            assertThat(fallbackCharged.get(), equalTo(0L));

            long bBeforeUnnamed = dsBCharged.get();
            runExternalSourcePlan(planner, threadPool, parquetSourceWithSplit(null));
            assertBusy(() -> {
                assertThat(producerPool.getActiveCount(), equalTo(0));
                assertThat(producerPool.getQueue().isEmpty(), equalTo(true));
                assertThat(ioPool.getActiveCount(), equalTo(0));
                assertThat(ioPool.getQueue().isEmpty(), equalTo(true));
                assertThat(fallbackCharged.get(), greaterThan(0L));
            });
            assertThat(dsACharged.get(), equalTo(aBeforeB));
            assertThat(dsBCharged.get(), equalTo(bBeforeUnnamed));
        } finally {
            terminate(threadPool);
        }
    }

    public void testPlanExternalFieldExtractRoutesFileReadPerDataset() throws Exception {
        TestThreadPool threadPool = new TestThreadPool(getTestName(), attributingBuilder("test-df-io"));
        try (DataSourceModule dataSourceModule = testFileDataSourceModule()) {
            var ioPool = (TaskExecutionTimeTrackingEsThreadPoolExecutor) threadPool.executor("test-df-io");
            OperatorFactoryRegistry registry = dataSourceModule.createOperatorFactoryRegistry(Runnable::run, ioPool);
            AtomicLong dsACharged = new AtomicLong();
            AtomicLong dsBCharged = new AtomicLong();
            AtomicLong fallbackCharged = new AtomicLong();
            var externalCompute = LocalExecutionPlanner.ExternalComputeContext.perDataset(
                new TaskId("test-node", 7),
                Map.of(
                    "ds_a",
                    (nanos, cpuNanos, finishNanos) -> dsACharged.addAndGet(nanos),
                    "ds_b",
                    (nanos, cpuNanos, finishNanos) -> dsBCharged.addAndGet(nanos)
                ),
                (nanos, cpuNanos, finishNanos) -> fallbackCharged.addAndGet(nanos)
            );
            ExternalFieldExtractOperator.Factory extractA = planExtractFactory(registry, externalCompute, "ds_a");
            runCharged(extractA.executor(), ioPool, 1);
            assertBusy(() -> assertThat(dsACharged.get(), greaterThan(0L)));
            assertThat(dsBCharged.get(), equalTo(0L));
            assertThat(fallbackCharged.get(), equalTo(0L));

            long aBeforeB = dsACharged.get();
            ExternalFieldExtractOperator.Factory extractB = planExtractFactory(registry, externalCompute, "ds_b");
            runCharged(extractB.executor(), ioPool, 2);
            assertBusy(() -> assertThat(dsBCharged.get(), greaterThan(0L)));
            assertThat(dsACharged.get(), equalTo(aBeforeB));
            assertThat(fallbackCharged.get(), equalTo(0L));
        } finally {
            terminate(threadPool);
        }
    }

    /**
     * When every column is pruned (e.g. {@code COUNT(*)} with no referenced fields), {@link ProjectAwayColumns}
     * inserts a single synthetic {@code "<all-fields-projected>"} attribute into the {@link ExternalSourceExec}
     * output. The planner must translate that sentinel into an empty {@code projectedColumns} list before
     * handing it to the format reader, so the reader can take its row-count-only fast path.
     */
    public void testExternalSourceCountStarYieldsEmptyProjection() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        SourceOperatorFactoryProvider provider = capturingProvider(captured);
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run);

        // Mirrors what ProjectAwayColumns inserts when COUNT(*) prunes every real column.
        List<Attribute> attrs = List.of(new ReferenceAttribute(Source.EMPTY, null, ProjectAwayColumns.ALL_FIELDS_PROJECTED, DataType.NULL));
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/data.ndjson",
            "file",
            attrs,
            Map.of(),
            Map.of(),
            null,
            10
        );

        planner(operatorFactoryRegistry).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            exec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );

        assertThat(captured.get(), notNullValue());
        assertThat(
            "COUNT(*) sentinel must arrive at the format reader as an empty projection",
            captured.get().projectedColumns(),
            equalTo(List.of())
        );
    }

    /**
     * Guards the partition-column seeding in {@link LocalExecutionPlanner} {@code planExternalSource}: on a data node
     * the coordinator's {@link FileList} is not serialized ({@code ExternalSourceExec.writeTo} drops it, so it
     * deserializes to {@code null}), so the Hive partition-column NAMES must instead be recovered from the serialized
     * {@code _partition.columns} stamp in {@code sourceMetadata} — read through the node-safe
     * {@code ExternalSourceExec.partitionColumnNames()} accessor. Without it
     * {@link SourceOperatorContext#partitionColumnNames()} is empty on the data node, {@code VirtualColumnIterator}
     * never materialises the partition column, and a distributed partition-column read attaches SQL {@code NULL}.
     * <p>
     * Here {@code fileList} is deliberately left {@code null} (the data-node shape) and the partition name {@code p} is
     * present in NEITHER the output attributes NOR a {@code FileList} — its only possible source is the stamp, so
     * seeing it in the resolved set pins exactly this read. The end-to-end value-attachment twin is
     * {@code ExternalHivePartitionDistributedValueIT}.
     */
    public void testExternalSourceReadsPartitionColumnNamesFromSourceMetadataStamp() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        SourceOperatorFactoryProvider provider = capturingProvider(captured);
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run);

        // Only the data column 'id' is in the output — the partition column 'p' is NOT, so the sole path that can put
        // it into partitionColumnNames is the serialized stamp read below.
        List<Attribute> attrs = List.of(
            new FieldAttribute(Source.EMPTY, "id", new EsField("id", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        ExternalSplit split = new FileSplit(
            "file",
            StoragePath.of("s3://test-bucket/warehouse/p=a/part-00000.parquet"),
            0,
            10,
            ".parquet",
            Map.of(),
            Map.of("p", "a")
        );

        // fileList left null (the data-node shape: the coordinator's resolved FileList is not serialized), so the
        // fileList partition-metadata branch contributes nothing and 'p' can only come from the _partition.columns stamp.
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://test-bucket/warehouse/*.parquet",
            "file",
            attrs,
            Map.of(),
            Map.of(SourceStatisticsSerializer.PARTITION_COLUMNS_KEY, List.of("p")),
            null, // pushedFilter
            10
        ).withSplits(List.of(split));

        planner(operatorFactoryRegistry).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            exec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );

        assertThat(captured.get(), notNullValue());
        assertThat(
            "partition column names must be recovered from the serialized _partition.columns stamp when the "
                + "coordinator FileList is absent (data-node read)",
            captured.get().partitionColumnNames(),
            equalTo(Set.of("p"))
        );
    }

    /**
     * The planner passes the partition stamp through and does not classify {@code _file.*} by name.
     * Ownership of those names is decided from the attributes at the operator factory.
     */
    public void testExternalSourceDoesNotAddFileMetadataNamesToPartitionStamp() throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        SourceOperatorFactoryProvider provider = capturingProvider(captured);
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run);

        List<Attribute> attrs = List.of(
            new FieldAttribute(
                Source.EMPTY,
                FileMetadataColumns.PATH,
                new EsField(FileMetadataColumns.PATH, DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
            )
        );
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://test-bucket/data/*.parquet",
            "file",
            attrs,
            Map.of(),
            Map.of(),
            null,
            10
        ).withSplits(
            List.of(new FileSplit("file", StoragePath.of("s3://test-bucket/data/f.parquet"), 0, 10, ".parquet", Map.of(), Map.of()))
        );

        planner(operatorFactoryRegistry).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            exec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );

        assertThat(captured.get(), notNullValue());
        assertThat(captured.get().partitionColumnNames(), equalTo(Set.of()));
    }

    public void testPlanUnmappedFieldExtractStoredSource() throws Exception {
        mappingKeepsUnmappedFields = true;
        var blockLoader = constructBlockLoader();
        assertThat(blockLoader.loader().toString(), startsWith("UnmappedFields.Named["));
    }

    /**
     * A shard reads a field it does not map from {@code _source} as a {@code keyword}: a column of another type that names the
     * field without a conversion reads null there, as on a shard that cannot hold it.
     */
    public void testPlanUnmappedFieldOfAnotherTypeReadsNull() throws Exception {
        mappingKeepsUnmappedFields = true;
        var blockLoader = constructBlockLoader(
            new FieldAttribute(
                Source.EMPTY,
                "potentially_unmapped",
                new EsField("potentially_unmapped", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
            )
        );
        assertThat(blockLoader.loader(), sameInstance(ConstantNull.INSTANCE));
    }

    /**
     * A shard whose mapping maps every field, and that skipped none, holds no unmapped field to read.
     */
    public void testPlanUnmappedFieldExtractStoredSourceWithoutUnmappedFields() throws Exception {
        var blockLoader = constructBlockLoader();
        assertThat(blockLoader.loader(), sameInstance(ConstantNull.INSTANCE));
    }

    /**
     * A synthetic {@code _source} keeps unmapped fields in {@code _ignored_source}, which no segment of these shards has.
     */
    public void testPlanUnmappedFieldExtractSyntheticSourceWithoutUnmappedFields() throws Exception {
        settings = Settings.builder().put(settings).put("index.mapping.source.mode", "synthetic").build();
        mappingKeepsUnmappedFields = true;

        var blockLoader = constructBlockLoader();
        assertThat(blockLoader.loader(), sameInstance(ConstantNull.INSTANCE));
    }

    public void testTimeSeries() throws IOException {
        int estimatedRowSize = estimatedRowSizeIsHuge ? randomIntBetween(20000, Integer.MAX_VALUE) : randomIntBetween(1, 50);
        EsQueryExec queryExec = new EsQueryExec(
            Source.EMPTY,
            EsIndexGenerator.esIndex("test").name(),
            IndexMode.STANDARD,
            List.of(),
            new Literal(Source.EMPTY, 10, DataType.INTEGER),
            List.of(),
            estimatedRowSize,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );
        TimeSeriesAggregateExec aggExec = new TimeSeriesAggregateExec(
            Source.EMPTY,
            queryExec,
            List.of(),
            List.of(new Alias(Source.EMPTY, "count(*)", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")))),
            AggregatorMode.SINGLE,
            List.of(),
            10,
            null
        );
        PlannerSettings plannerSettings = new PlannerSettings(
            DataPartitioning.AUTO,
            PlannerSettings.DEFAULTS.docsThresholdForAutoPartitioning(),
            ByteSizeValue.ofMb(1),
            10_000,
            ByteSizeValue.ofMb(1),
            between(1, 10000),
            randomDoubleBetween(0.1, 1.0, true),
            PlannerSettings.TIME_SERIES_TARGET_CHUNK_ROWS.getDefault(Settings.EMPTY),
            between(0, 1000),
            MappedFieldType.BlockLoaderContext.DEFAULT_ORDINALS_BYTE_SIZE,
            MappedFieldType.BlockLoaderContext.DEFAULT_SCRIPT_BYTE_SIZE,
            10,
            PlannerSettings.SOURCE_RESERVATION_FACTOR.getDefault(Settings.EMPTY),
            PlannerSettings.BYTES_REF_RAM_OVERESTIMATE_THRESHOLD.getDefault(Settings.EMPTY),
            PlannerSettings.BYTES_REF_RAM_OVERESTIMATE_FACTOR.getDefault(Settings.EMPTY),
            PlannerSettings.DOC_SEQUENCE_BYTES_REF_FIELD_THRESHOLD.getDefault(Settings.EMPTY),
            PlannerSettings.PARALLEL_OPERATOR_PROMOTION_THRESHOLD_ROWS.getDefault(Settings.EMPTY),
            PlannerSettings.PARALLEL_OPERATOR_MAX_WORKERS.getDefault(Settings.EMPTY),
            PlannerSettings.IN_SUBQUERY_HASH_JOIN_THRESHOLD.getDefault(Settings.EMPTY),
            PlannerSettings.DEFAULTS.minCompetitiveTimestampOptimizationEnabled(),
            PlannerSettings.DEFAULTS.minCompetitiveGlobalMergeEnabled(),
            PlannerSettings.DEFAULTS.crossNodeTopKBoundEnabled(),
            PlannerSettings.DEFAULTS.minCompetitiveGlobalMergeBatchPages(),
            PlannerSettings.DEFAULTS.minCompetitiveGlobalMergeMaxPendingKeys(),
            PlannerSettings.DEFAULTS.aggregationPartitioningCountThreshold(),
            PlannerSettings.DEFAULTS.aggregationPartitioningMemoryThreshold(),
            PlannerSettings.DEFAULTS.tsInfoSampleMinRows(),
            PlannerSettings.DEFAULTS.tsInfoSampleLimitMultiplier(),
            PlannerSettings.DEFAULTS.tsInfoPartialEmitThreshold(),
            PlannerSettings.DEFAULTS.wideRowPageSize(),
            PlannerSettings.DEFAULTS.aggregationBlockHashRunCombineEnabled()
        );
        LocalExecutionPlanner.LocalExecutionPlan plan = planner().plan(
            "test",
            FoldContext.small(),
            plannerSettings,
            aggExec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertThat(plan.driverFactories.size(), lessThanOrEqualTo(pragmas.taskConcurrency()));
        LocalExecutionPlanner.DriverSupplier supplier = plan.driverFactories.get(0).driverSupplier();
        var factory = (LuceneSourceOperator.Factory) supplier.physicalOperation().sourceOperatorFactory;
        if (estimatedRowSizeIsHuge) {
            assertThat(factory.maxPageSize(), equalTo(128));
        } else {
            assertThat(factory.maxPageSize(), equalTo(2048));
        }
    }

    /**
     * When the child EsQueryExec contains a {@code _doc} attribute, the planner should
     * build the full LuceneSourceOperator pipeline for MetricsInfoExec.
     */
    public void testPlanMetricsInfoBuildsLuceneSourceWhenDocAttributePresent() throws IOException {
        FieldAttribute docAttr = new FieldAttribute(Source.EMPTY, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
        EsQueryExec queryExec = new EsQueryExec(
            Source.EMPTY,
            EsIndexGenerator.esIndex("test").name(),
            IndexMode.STANDARD,
            List.of(docAttr),
            null,
            null,
            1,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );

        List<Attribute> outputAttrs = buildMetricsInfoAttributes();
        MetricsInfoExec metricsInfoExec = new MetricsInfoExec(
            Source.EMPTY,
            queryExec,
            outputAttrs,
            outputAttrs,
            MetricsInfoExec.Mode.INITIAL
        );

        LocalExecutionPlanner.LocalExecutionPlan plan = planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            metricsInfoExec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertThat(plan.driverFactories.size(), equalTo(1));
        var sourceFactory = plan.driverFactories.get(0).driverSupplier().physicalOperation().sourceOperatorFactory;
        assertThat(
            "Expected LuceneSourceOperator when EsQueryExec child has _doc",
            sourceFactory,
            instanceOf(LuceneSourceOperator.Factory.class)
        );
    }

    /**
     * When the child plan does not contain a {@code _doc} attribute,
     * the planner should correctly fall back to an empty source.
     */
    public void testPlanMetricsInfoEmptySourceWhenNoDocAttribute() throws IOException {
        EsQueryExec queryExec = new EsQueryExec(
            Source.EMPTY,
            EsIndexGenerator.esIndex("test").name(),
            IndexMode.STANDARD,
            List.of(),
            null,
            null,
            1,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );

        List<Attribute> outputAttrs = buildMetricsInfoAttributes();
        MetricsInfoExec metricsInfoExec = new MetricsInfoExec(
            Source.EMPTY,
            queryExec,
            outputAttrs,
            outputAttrs,
            MetricsInfoExec.Mode.INITIAL
        );

        LocalExecutionPlanner.LocalExecutionPlan plan = planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            metricsInfoExec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertThat(plan.driverFactories.size(), equalTo(1));
        var sourceFactory = plan.driverFactories.get(0).driverSupplier().physicalOperation().sourceOperatorFactory;
        assertThat(
            "Expected LocalSourceOperator (empty source) when no _doc attribute is present",
            sourceFactory,
            instanceOf(LocalSourceOperator.LocalSourceFactory.class)
        );
    }

    public void testStreamingOutput() throws IOException {
        int estimatedRowSize = randomEstimatedRowSize(estimatedRowSizeIsHuge);
        EsQueryExec esQueryExec = new EsQueryExec(
            Source.EMPTY,
            EsIndexGenerator.esIndex("test").name(),
            IndexMode.STANDARD,
            List.of(),
            null,
            null,
            estimatedRowSize,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );
        PageStreamPublisher pageStream = new PageStreamPublisher();
        StreamingOutputExec streamingOutput = new StreamingOutputExec(Source.EMPTY, esQueryExec, pageStream);

        LocalExecutionPlanner.LocalExecutionPlan plan = planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            streamingOutput,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );

        assertThat(plan.driverFactories.size(), lessThanOrEqualTo(pragmas.taskConcurrency()));
        var physicalOperation = plan.driverFactories.get(0).driverSupplier().physicalOperation();
        assertThat(physicalOperation.sourceOperatorFactory, instanceOf(LuceneSourceOperator.Factory.class));
        var sinkFactory = (StreamingPageOperator.Factory) physicalOperation.sinkOperatorFactory;
        assertThat(sinkFactory.stream(), sameInstance(pageStream));
        assertThat(sinkFactory.alignment(), notNullValue());
    }

    private static List<Attribute> buildMetricsInfoAttributes() {
        List<Attribute> attributes = new ArrayList<>();
        for (String name : MetricsInfo.ATTRIBUTES) {
            attributes.add(new ReferenceAttribute(Source.EMPTY, null, name, DataType.KEYWORD));
        }
        return attributes;
    }

    private ValuesSourceReaderOperator.LoaderAndConverter constructBlockLoader() throws IOException {
        return constructBlockLoader(
            new FieldAttribute(Source.EMPTY, "potentially_unmapped", new PotentiallyUnmappedKeywordEsField("potentially_unmapped"))
        );
    }

    private ValuesSourceReaderOperator.LoaderAndConverter constructBlockLoader(FieldAttribute attribute) throws IOException {
        EsQueryExec queryExec = new EsQueryExec(
            Source.EMPTY,
            EsIndexGenerator.esIndex("test").name(),
            IndexMode.STANDARD,
            List.of(new FieldAttribute(Source.EMPTY, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD)),
            null,
            null,
            between(1, 1000),
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );
        FieldExtractExec fieldExtractExec = new FieldExtractExec(
            Source.EMPTY,
            queryExec,
            List.of(attribute),
            MappedFieldType.FieldExtractPreference.NONE
        );
        var plan = planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            fieldExtractExec,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        var p = plan.driverFactories.get(0).driverSupplier().physicalOperation();
        var fieldInfo = ((ValuesSourceReaderOperator.Factory) p.intermediateOperatorFactories.get(0)).fields().get(0);
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, TestBlockFactory.getNonBreakingInstance(), null);
        return fieldInfo.buildLoader().build(driverContext, 0);
    }

    /**
     * NESTED_EXPAND sizes its pages by the rows they end up holding. A parent field read after the expansion is loaded
     * by a {@link FieldExtractExec} above it into those pages, so it makes them smaller, as it does when loaded below.
     */
    public void testNestedExpandPageSizeCountsParentFieldsLoadedAfterIt() throws IOException {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        NestedExpandExec childOnly = nestedExpandPlan("FROM ne | NESTED_EXPAND items | KEEP items.sku | LIMIT 10");
        NestedExpandExec parentAfter = nestedExpandPlan("FROM ne | NESTED_EXPAND items | KEEP id, items.sku | LIMIT 10");
        NestedExpandExec parentBefore = nestedExpandPlan(
            "FROM ne | EVAL x = CONCAT(id, \"-\") | NESTED_EXPAND items | KEEP id, x, items.sku | LIMIT 10"
        );
        assertFalse(extractsBelow(parentAfter, "id"));
        assertTrue(extractsBelow(parentBefore, "id"));
        int childOnlyPageSize = nestedExpandPageSize(childOnly);
        assertThat(nestedExpandPageSize(parentAfter), lessThan(childOnlyPageSize));
        assertThat(nestedExpandPageSize(parentBefore), lessThan(childOnlyPageSize));
    }

    public void testNestedExpandPageSizeCountsTheNestedObjectsOfTheParentItReturns() throws IOException {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        NestedExpandExec withKeyword = nestedExpandPlan("FROM ne | NESTED_EXPAND items | KEEP id, items.sku | LIMIT 10");
        NestedExpandExec withParent = nestedExpandPlan("FROM ne | NESTED_EXPAND items | KEEP items, items.sku | LIMIT 10");
        assertThat(nestedExpandPageSize(withParent), lessThan(nestedExpandPageSize(withKeyword)));
    }

    public void testNestedExpandPageSizeFollowsThePageSizePragma() throws IOException {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        NestedExpandExec expand = nestedExpandPlan("FROM ne | NESTED_EXPAND items | KEEP id, items.sku | LIMIT 10");
        int pageSize = randomValueOtherThan(nestedExpandPageSize(expand), () -> randomIntBetween(1, 10_000));
        LocalExecutionPlanner planner = planner(
            null,
            Settings.EMPTY,
            new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), pageSize).build())
        );
        assertThat(nestedExpandPageSize(expand, planner), equalTo(pageSize));
    }

    private NestedExpandExec nestedExpandPlan(String query) throws IOException {
        Configuration config = config();
        var analyzer = nestedAnalyzer(TransportVersion.current()).configuration(config).buildAnalyzer();
        return new TestPlannerOptimizer(config, analyzer).plan(query).collect(NestedExpandExec.class).getFirst();
    }

    private static boolean extractsBelow(NestedExpandExec expand, String field) {
        return expand.child()
            .anyMatch(
                p -> p instanceof FieldExtractExec extract && extract.attributesToExtract().stream().anyMatch(a -> a.name().equals(field))
            );
    }

    private int nestedExpandPageSize(NestedExpandExec expand) throws IOException {
        return nestedExpandPageSize(expand, planner());
    }

    private int nestedExpandPageSize(NestedExpandExec expand, LocalExecutionPlanner planner) throws IOException {
        LocalExecutionPlanner.LocalExecutionPlan local = planner.plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            expand,
            EmptyIndexedByShardId.instance(),
            false
        );
        return local.driverFactories.stream()
            .flatMap(d -> d.driverSupplier().physicalOperation().intermediateOperatorFactories.stream())
            .filter(f -> f instanceof NestedExpandOperator.Factory)
            .map(f -> ((NestedExpandOperator.Factory) f).pageSize())
            .findFirst()
            .orElseThrow();
    }

    private int randomEstimatedRowSize(boolean huge) {
        int hugeBoundary = SourceOperator.TARGET_PAGE_SIZE / SourceOperator.MIN_TARGET_PAGE_SIZE;
        return huge ? between(hugeBoundary, Integer.MAX_VALUE) : between(1, hugeBoundary);
    }

    private Matcher<Integer> maxPageSizeMatcher(boolean estimatedRowSizeIsHuge, int estimatedRowSize) {
        int byTarget = SourceOperator.TARGET_PAGE_SIZE / estimatedRowSize;
        long byJumbo = PlannerSettings.DEFAULTS.valuesLoadingJumboSize().getBytes() / estimatedRowSize;
        int floor = (int) Math.min(PlannerSettings.DEFAULTS.wideRowPageSize(), byJumbo);
        if (estimatedRowSizeIsHuge) {
            // Huge rows get no more than MIN_TARGET_PAGE_SIZE rows from the target size alone
            return equalTo(Math.max(SourceOperator.MIN_TARGET_PAGE_SIZE, floor));
        }
        return equalTo(Math.max(byTarget, Math.max(SourceOperator.MIN_TARGET_PAGE_SIZE, floor)));
    }

    public void testSourcePageSizeNarrowRows() {
        int estimatedRowSize = between(1, SourceOperator.TARGET_PAGE_SIZE / 256);
        assertThat(
            LocalExecutionPlanner.sourcePageSize(estimatedRowSize, ByteSizeValue.ofMb(between(1, 100)).getBytes(), 256),
            equalTo(SourceOperator.TARGET_PAGE_SIZE / estimatedRowSize)
        );
    }

    public void testSourcePageSizeWideRowsUseFloor() {
        // 385 keyword fields at 50 bytes each
        int estimatedRowSize = 385 * 50;
        assertThat(LocalExecutionPlanner.sourcePageSize(estimatedRowSize, ByteSizeValue.ofMb(8).getBytes(), 256), equalTo(256));
    }

    public void testSourcePageSizeWideRowsCappedByJumbo() {
        int estimatedRowSize = 385 * 50;
        long jumboBytes = ByteSizeValue.ofMb(1).getBytes();
        assertThat(LocalExecutionPlanner.sourcePageSize(estimatedRowSize, jumboBytes, 256), equalTo((int) (jumboBytes / estimatedRowSize)));
    }

    public void testSourcePageSizeVeryWideRowsUseMinTarget() {
        int estimatedRowSize = between(ByteSizeValue.ofMb(1).bytesAsInt(), Integer.MAX_VALUE);
        assertThat(
            LocalExecutionPlanner.sourcePageSize(estimatedRowSize, ByteSizeValue.ofMb(1).getBytes(), 256),
            equalTo(SourceOperator.MIN_TARGET_PAGE_SIZE)
        );
    }

    public void testSourcePageSizeFloorDisabled() {
        int estimatedRowSize = between(SourceOperator.TARGET_PAGE_SIZE / SourceOperator.MIN_TARGET_PAGE_SIZE, Integer.MAX_VALUE);
        assertThat(
            LocalExecutionPlanner.sourcePageSize(estimatedRowSize, Long.MAX_VALUE, between(0, SourceOperator.MIN_TARGET_PAGE_SIZE)),
            equalTo(SourceOperator.MIN_TARGET_PAGE_SIZE)
        );
    }

    public void testSourcePageSizeNeverBelowTarget() {
        int estimatedRowSize = between(1, Integer.MAX_VALUE);
        int wideRowPageSize = between(0, 10_000);
        long jumboBytes = randomLongBetween(0, ByteSizeValue.ofGb(1).getBytes());
        int pageSize = LocalExecutionPlanner.sourcePageSize(estimatedRowSize, jumboBytes, wideRowPageSize);
        assertThat(pageSize, greaterThanOrEqualTo(SourceOperator.MIN_TARGET_PAGE_SIZE));
        assertThat(pageSize, greaterThanOrEqualTo(SourceOperator.TARGET_PAGE_SIZE / estimatedRowSize));
        assertThat(
            pageSize,
            lessThanOrEqualTo(
                Math.max(SourceOperator.TARGET_PAGE_SIZE / estimatedRowSize, Math.max(SourceOperator.MIN_TARGET_PAGE_SIZE, wideRowPageSize))
            )
        );
    }

    /**
     * A {@link SourceOperatorFactoryProvider} that captures the {@link SourceOperatorContext} the planner hands it and
     * returns a no-op {@link SourceOperator} (never produces a page). Lets a test assert on the context the planner
     * built for an external source without running a real read.
     */
    private static SourceOperatorFactoryProvider capturingProvider(AtomicReference<SourceOperatorContext> captured) {
        return context -> {
            captured.set(context);
            return new SourceOperator.SourceOperatorFactory() {
                @Override
                public SourceOperator get(DriverContext driverContext) {
                    return new SourceOperator() {
                        @Override
                        public Page getOutput() {
                            return null;
                        }

                        @Override
                        public boolean isFinished() {
                            return true;
                        }

                        @Override
                        public void finish() {}

                        @Override
                        public void close() {}
                    };
                }

                @Override
                public String describe() {
                    return "test-source";
                }
            };
        };
    }

    public void testInlineStatsDropsPositionsAndMovesGroupingKeyInOneProjection() throws IOException {
        HashJoin template = repeatedKeyHashJoin(JoinTypes.LEFT, longs(1, 2), longs(10, 20), longs(2, 1), longs(200, 100));
        InlineJoin inline = new InlineJoin(Source.EMPTY, template.left(), template.right(), template.config());
        PhysicalPlan plan = new Mapper().map(new Versioned<>(inline, TransportVersion.current()));
        var operation = planHashJoin(plan).driverFactories.getFirst().driverSupplier().physicalOperation();

        assertThat(
            operation.intermediateOperatorFactories.stream().map(Object::getClass).toList(),
            contains(RowInTableLookupOperator.Factory.class, ColumnLoadOperator.Factory.class, ProjectOperator.ProjectOperatorFactory.class)
        );
        assertThat(operation.intermediatePlanNodeIds.getLast(), equalTo(plan.planId().toString()));
        assertThat(longRows(runPlanned(operation)), equalTo(List.of(List.of(10L, 100L, 1L), List.of(20L, 200L, 2L))));
    }

    public void testPlanHashJoinManyToOne() throws IOException {
        // LEFT hash-join emits the lookup ordinal and loads values; FilterExec drops misses (null ordinal);
        // the final Project drops the ordinal.
        assertThat(
            planHashJoinFactories(false),
            contains(
                RowInTableLookupOperator.Factory.class,
                ColumnLoadOperator.Factory.class,
                FilterOperator.FilterOperatorFactory.class,
                ProjectOperator.ProjectOperatorFactory.class
            )
        );
    }

    public void testPlanHashJoinOneToOneHasDistinctByGuard() throws IOException {
        // unique=true adds an OrdinalIntKeyFactory guard after the filter, keyed on the lookup ordinal
        // (unique per build row), independent of the join key types and count.
        assertThat(
            planHashJoinFactories(true),
            contains(
                RowInTableLookupOperator.Factory.class,
                ColumnLoadOperator.Factory.class,
                FilterOperator.FilterOperatorFactory.class,
                DistinctByOperator.OrdinalIntKeyFactory.class,
                ProjectOperator.ProjectOperatorFactory.class
            )
        );
    }

    public void testHashJoinUniqueDuplicateBuildKeyThrows() {
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> runHashJoin(hashJoinExec(true, new long[] { 10 }, new long[] { 10, 10, 20 }, new long[] { 100, 100, 200 }))
        );
        assertThat(e.getMessage(), containsString("found a duplicate row"));
    }

    public void testHashJoinManyToOneGathersAndDropsMisses() throws IOException {
        // group_left: many probe rows per build row; the miss (99) is dropped by the inner-join filter.
        List<Page> results = runHashJoin(
            hashJoinExec(false, new long[] { 10, 20, 10, 99, 30 }, new long[] { 10, 20, 30 }, new long[] { 100, 200, 300 })
        );
        assertHashJoinOutput(results, List.of(10L, 20L, 10L, 30L), List.of(100L, 200L, 100L, 300L));
    }

    public void testHashJoinOneToOneUniqueProbe() throws IOException {
        List<Page> results = runHashJoin(
            hashJoinExec(true, new long[] { 10, 20, 30 }, new long[] { 10, 20, 30 }, new long[] { 100, 200, 300 })
        );
        assertHashJoinOutput(results, List.of(10L, 20L, 30L), List.of(100L, 200L, 300L));
    }

    public void testHashJoinOneToOneProbeDuplicatesThrows() {
        // unique=true requires probe-side uniqueness; duplicate probe keys matching the same build row throw.
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> runHashJoin(hashJoinExec(true, new long[] { 10, 20, 10 }, new long[] { 10, 20, 30 }, new long[] { 100, 200, 300 }))
        );
        assertThat(e.getMessage(), equalTo("input must not have duplicates when [failOnDuplicate] set to [true]"));
    }

    public void testHashJoinDuplicateBuildKeyThrows() {
        // A duplicate key on the build ("one") side is rejected when the lookup table is built.
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> runHashJoin(hashJoinExec(false, new long[] { 10 }, new long[] { 10, 10, 20 }, new long[] { 100, 100, 200 }))
        );
        assertThat(e.getMessage(), containsString("found a duplicate row"));
    }

    public void testHashJoinManyToOneFanOutAllowsProbeDuplicates() throws IOException {
        // group_left: several probe rows share one build key. Unlike 1:1 there is no guard, so probe
        // duplicates are allowed and each row fans out carrying the same build value.
        List<Page> results = runHashJoin(
            hashJoinExec(false, new long[] { 10, 10, 10, 20 }, new long[] { 10, 20 }, new long[] { 100, 200 })
        );
        assertHashJoinOutput(results, List.of(10L, 10L, 10L, 20L), List.of(100L, 100L, 100L, 200L));
    }

    public void testHashJoinMultiColumnKey() throws IOException {
        // The real join key spans (labels..., step): a match requires equality on BOTH key columns.
        // Probe (10, 2) matches only the first column of build (10, 1) -> miss, dropped.
        PhysicalPlan hashJoin = hashJoinExec(
            false,
            List.of(new long[] { 10, 20, 10 }, new long[] { 1, 1, 2 }), // probe (k0, k1)
            List.of(new long[] { 10, 20, 30 }, new long[] { 1, 1, 1 }), // build (k0, k1)
            List.of(new long[] { 100, 200, 300 })                       // build v0
        );
        assertHashJoinRows(runHashJoin(hashJoin), List.of(List.of(10L, 1L, 100L), List.of(20L, 1L, 200L)));
    }

    public void testHashJoinCopiesMultipleBuildColumns() throws IOException {
        // group_left(l1, l2): more than one build column is gathered onto each surviving probe row.
        PhysicalPlan hashJoin = hashJoinExec(
            false,
            List.of(new long[] { 10, 20, 10 }),                        // probe (k0)
            List.of(new long[] { 10, 20 }),                            // build (k0)
            List.of(new long[] { 100, 200 }, new long[] { 111, 222 })  // build (v0, v1)
        );
        assertHashJoinRows(runHashJoin(hashJoin), List.of(List.of(10L, 100L, 111L), List.of(20L, 200L, 222L), List.of(10L, 100L, 111L)));
    }

    public void testHashJoinEmptyBuildProducesNoRows() throws IOException {
        // Empty "one" side -> every probe row misses -> the inner join drops everything.
        List<Page> results = runHashJoin(hashJoinExec(false, new long[] { 10, 20 }, new long[] {}, new long[] {}));
        assertHashJoinOutput(results, List.of(), List.of());
    }

    public void testHashJoinEmptyProbeProducesNoRows() throws IOException {
        List<Page> results = runHashJoin(hashJoinExec(false, new long[] {}, new long[] { 10, 20 }, new long[] { 100, 200 }));
        assertHashJoinOutput(results, List.of(), List.of());
    }

    public void testHashJoinAllProbeRowsMissProduceNoRows() throws IOException {
        // Non-empty build, but no probe key exists on the build side -> empty inner-join result.
        List<Page> results = runHashJoin(hashJoinExec(false, new long[] { 1, 2, 3 }, new long[] { 10, 20 }, new long[] { 100, 200 }));
        assertHashJoinOutput(results, List.of(), List.of());
    }

    public void testHashJoinMultivaluedBuildKeyThrows() {
        // The lookup table only supports single-valued keys; a multivalued build key is rejected.
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        ReferenceAttribute buildKey = new ReferenceAttribute(Source.EMPTY, "k0", DataType.LONG);
        ReferenceAttribute buildValue = new ReferenceAttribute(Source.EMPTY, "v0", DataType.LONG);
        LongBlock.Builder keyBuilder = blockFactory.newLongBlockBuilder(2);
        keyBuilder.beginPositionEntry().appendLong(10).appendLong(20).endPositionEntry(); // multivalued key
        keyBuilder.appendLong(30);
        LocalRelation build = new LocalRelation(
            Source.EMPTY,
            List.of(buildKey, buildValue),
            LocalSupplier.of(new Page(keyBuilder.build(), blockFactory.newLongArrayVector(new long[] { 100, 200 }, 2).asBlock()))
        );
        ReferenceAttribute probeKey = new ReferenceAttribute(Source.EMPTY, "k0", DataType.LONG);
        LocalRelation probe = new LocalRelation(
            Source.EMPTY,
            List.of(probeKey),
            LocalSupplier.of(new Page(blockFactory.newLongArrayVector(new long[] { 10 }, 1).asBlock()))
        );
        PhysicalPlan hashJoin = hashJoinPhysical(false, probe, build, List.of(probeKey), List.of(buildKey), List.of(buildValue));
        var e = expectThrows(IllegalArgumentException.class, () -> runHashJoin(hashJoin));
        assertThat(e.getMessage(), containsString("only single valued keys are supported"));
    }

    public void testHashJoinReadsCopyingLocalSupplierWithoutCopying() throws IOException {
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        AtomicInteger gets = new AtomicInteger();
        AtomicInteger peeks = new AtomicInteger();
        Page buildPage = new Page(
            blockFactory.newLongArrayVector(new long[] { 10, 20, 30 }, 3).asBlock(),
            blockFactory.newLongArrayVector(new long[] { 100, 200, 300 }, 3).asBlock()
        );
        // The copy that get() makes uses a non-breaking block factory, so counting the calls is the only way to observe it
        LocalSupplier counting = new CopyingLocalSupplier(buildPage) {
            @Override
            public Page get() {
                gets.incrementAndGet();
                return super.get();
            }

            @Override
            public Page peek() {
                peeks.incrementAndGet();
                return super.peek();
            }
        };
        ReferenceAttribute buildKey = new ReferenceAttribute(Source.EMPTY, "k0", DataType.LONG);
        ReferenceAttribute buildValue = new ReferenceAttribute(Source.EMPTY, "v0", DataType.LONG);
        LocalRelation build = new LocalRelation(Source.EMPTY, List.of(buildKey, buildValue), counting);
        ReferenceAttribute probeKey = new ReferenceAttribute(Source.EMPTY, "k0", DataType.LONG);
        LocalRelation probe = new LocalRelation(
            Source.EMPTY,
            List.of(probeKey),
            LocalSupplier.of(new Page(blockFactory.newLongArrayVector(new long[] { 10, 20, 10 }, 3).asBlock()))
        );
        PhysicalPlan hashJoin = hashJoinPhysical(false, probe, build, List.of(probeKey), List.of(buildKey), List.of(buildValue));

        var plan = planHashJoin(hashJoin);
        assertThat(gets.get(), equalTo(0));
        assertThat(peeks.get(), equalTo(1));

        List<Page> results = runPlanned(plan.driverFactories.get(0).driverSupplier().physicalOperation());
        assertHashJoinOutput(results, List.of(10L, 20L, 10L), List.of(100L, 200L, 100L));
        assertThat(gets.get(), equalTo(0));
    }

    public void testRepeatedKeyHashJoinExpandsMatchesBeforeLoadingValues() throws IOException {
        HashJoin join = repeatedKeyHashJoin(JoinTypes.LEFT, longs(1), longs(10), longs(1, 1), longs(100, 101));
        assertThat(
            operatorFactoryClasses(mapHashJoin(join)),
            contains(
                RowInTableLookupOperator.Factory.class,
                MvExpandOperator.Factory.class,
                ColumnLoadOperator.Factory.class,
                ProjectOperator.ProjectOperatorFactory.class
            )
        );
    }

    /**
     * A probe row comes out once for each build row with its key. LEFT also keeps a probe row that matches nothing, with null
     * build values, and INNER drops it.
     */
    public void testRepeatedKeyHashJoinExpandsMatches() throws IOException {
        List<List<Long>> matched = List.of(
            List.of(1L, 10L, 100L),
            List.of(1L, 10L, 101L),
            List.of(1L, 11L, 100L),
            List.of(1L, 11L, 101L),
            List.of(3L, 30L, 300L)
        );
        List<List<Long>> left = new ArrayList<>(matched);
        left.add(2, Arrays.asList(2L, 20L, null));
        for (JoinType type : List.of(JoinTypes.LEFT, JoinTypes.INNER)) {
            HashJoin join = repeatedKeyHashJoin(type, longs(1, 2, 1, 3), longs(10, 20, 11, 30), longs(1, 1, 3), longs(100, 101, 300));
            assertThat(longRows(runHashJoin(mapHashJoin(join))), equalTo(type == JoinTypes.LEFT ? left : matched));
        }
    }

    /**
     * A probe row with more matches than fit in a page is spread over several, each holding at most as many matches as a
     * {@code LOOKUP JOIN} lookup page.
     */
    public void testRepeatedKeyHashJoinSplitsManyMatchesIntoLookupSizedPages() throws IOException {
        int pageSize = LookupQueryOperator.DEFAULT_MAX_PAGE_SIZE;
        int matches = 2 * pageSize + between(1, pageSize - 1);
        long[] buildKeys = new long[matches];
        Arrays.fill(buildKeys, 1);
        long[] buildValues = LongStream.range(0, matches).toArray();
        HashJoin join = repeatedKeyHashJoin(JoinTypes.LEFT, longs(1), longs(10), longs(buildKeys), longs(buildValues));

        List<Page> pages = runHashJoin(mapHashJoin(join));
        assertThat(pages.stream().map(Page::getPositionCount).toList(), equalTo(List.of(pageSize, pageSize, matches - 2 * pageSize)));
        assertThat(longRows(pages).stream().map(row -> row.get(2)).toList(), equalTo(LongStream.range(0, matches).boxed().toList()));
    }

    /**
     * With no build values to load, the matches are still expanded: the probe row repeats once for each.
     */
    public void testRepeatedKeyHashJoinWithoutBuildValuesStillExpandsMatches() throws IOException {
        HashJoin join = repeatedKeyHashJoin(JoinTypes.INNER, longs(1, 2), longs(10, 20), longs(1, 1, 2), null);
        assertThat(longRows(runHashJoin(mapHashJoin(join))), equalTo(List.of(List.of(1L, 10L), List.of(1L, 10L), List.of(2L, 20L))));
    }

    /**
     * A multivalued key on either side matches nothing, as in {@code LOOKUP JOIN}, and the join warns.
     */
    public void testRepeatedKeyHashJoinMultivaluedKeyMatchesNothing() throws IOException {
        HashJoin join = repeatedKeyHashJoin(
            JoinTypes.LEFT,
            longColumn(List.of(1L, 3L), 1L, 3L),
            longs(10, 20, 30),
            longColumn(1L, List.of(1L, 3L), 3L),
            longs(100, 200, 300)
        );
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        DriverContext driverContext = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
        List<List<Long>> rows = longRows(
            runPlanned(planHashJoin(mapHashJoin(join)).driverFactories.get(0).driverSupplier().physicalOperation(), driverContext)
        );
        // The probe and build values: a multivalued key, on either side, joins nothing.
        assertThat(
            rows.stream().map(row -> row.subList(1, 3)).toList(),
            equalTo(List.of(Arrays.asList(10L, null), List.of(20L, 100L), List.of(30L, 300L)))
        );
        assertThat(
            driverContext.warnings(),
            contains(
                "Line 1:1: evaluation of [join] failed, treating result as null. Only first 20 failures recorded.",
                "Line 1:1: java.lang.IllegalArgumentException: JOIN encountered multi-value"
            )
        );
    }

    /**
     * A null key matches nothing, as in {@code LOOKUP JOIN}: the build row with one is never joined, and a probe row with one
     * comes out once with null build values rather than matching it.
     */
    public void testRepeatedKeyHashJoinNullKeyMatchesNothing() throws IOException {
        HashJoin join = repeatedKeyHashJoin(
            JoinTypes.LEFT,
            longColumn(1L, null, 2L),
            longs(10, 15, 20),
            longColumn(1L, null, 1L),
            longs(100, 200, 101)
        );
        assertThat(
            longRows(runHashJoin(mapHashJoin(join))),
            equalTo(List.of(List.of(1L, 10L, 100L), List.of(1L, 10L, 101L), Arrays.asList(null, 15L, null), Arrays.asList(2L, 20L, null)))
        );
    }

    public void testRepeatedKeyHashJoinWithKeyNullabilityMismatch() throws IOException {
        for (JoinType type : List.of(JoinTypes.LEFT, JoinTypes.INNER)) {
            HashJoin join = repeatedKeyHashJoin(type, longs(1, 2), longs(10, 20), longColumn((Object) null), longs(100), Nullability.TRUE);
            List<List<Long>> expected = type == JoinTypes.LEFT
                ? List.of(Arrays.asList(1L, 10L, null), Arrays.asList(2L, 20L, null))
                : List.of();
            assertThat(longRows(runHashJoin(mapHashJoin(join))), equalTo(expected));
        }
    }

    /**
     * A long column whose values may be null, or a list for a multivalued position.
     */
    private static Block longColumn(Object... values) {
        List<List<Object>> rows = Arrays.stream(values).map(Collections::singletonList).toList();
        return BlockUtils.fromList(TestBlockFactory.getNonBreakingInstance(), rows)[0];
    }

    /**
     * A logical {@link HashJoin} with repeated keys over local data, joining a probe key and value to a build key and, unless
     * {@code buildValues} is null, a build value.
     */
    private static HashJoin repeatedKeyHashJoin(JoinType type, Block probeKeys, Block probeValues, Block buildKeys, Block buildValues) {
        return repeatedKeyHashJoin(type, probeKeys, probeValues, buildKeys, buildValues, Nullability.FALSE);
    }

    private static HashJoin repeatedKeyHashJoin(
        JoinType type,
        Block probeKeys,
        Block probeValues,
        Block buildKeys,
        Block buildValues,
        Nullability relationKeyNullability
    ) {
        ReferenceAttribute probeKey = new ReferenceAttribute(Source.EMPTY, "k", DataType.LONG);
        ReferenceAttribute probeValue = new ReferenceAttribute(Source.EMPTY, "lv", DataType.LONG);
        LocalRelation probe = new LocalRelation(
            Source.EMPTY,
            List.of(probeKey.withNullability(relationKeyNullability), probeValue),
            LocalSupplier.of(new Page(probeKeys, probeValues))
        );
        ReferenceAttribute buildKey = new ReferenceAttribute(Source.EMPTY, "k", DataType.LONG);
        List<Attribute> buildOutput = new ArrayList<>(List.of(buildKey.withNullability(relationKeyNullability)));
        List<Attribute> addedFields = new ArrayList<>();
        Page buildPage = new Page(buildKeys);
        if (buildValues != null) {
            ReferenceAttribute buildValue = new ReferenceAttribute(Source.EMPTY, "rv", DataType.LONG);
            buildOutput.add(buildValue);
            addedFields.add(buildValue);
            buildPage = buildPage.appendBlock(buildValues);
        }
        LocalRelation build = new LocalRelation(Source.EMPTY, buildOutput, LocalSupplier.of(buildPage));
        HashJoin.Kind kind = type == JoinTypes.LEFT ? HashJoin.Kind.ESQL_LEFT_OUTER_JOIN : HashJoin.Kind.ESQL_INNER_JOIN;
        return new HashJoin(new Source(1, 0, "join"), probe, build, List.of(probeKey), List.of(buildKey), addedFields, kind);
    }

    private static PhysicalPlan mapHashJoin(HashJoin join) {
        return new Mapper().map(new Versioned<>(join, TransportVersion.current()));
    }

    private static Block longs(long... values) {
        return TestBlockFactory.getNonBreakingInstance().newLongArrayVector(values, values.length).asBlock();
    }

    /**
     * Builds the physical plan shape Mapper produces for HashJoin:
     * LEFT HashJoin(lookup ordinal as added field) -> Filter(ordinal IS NOT NULL) -> [DistinctBy(ordinal) when unique] -> Project.
     */
    private PhysicalPlan hashJoinExec(boolean unique, long[] probeKeys, long[] buildKeys, long[] buildValues) {
        return hashJoinExec(unique, List.of(probeKeys), List.of(buildKeys), List.of(buildValues));
    }

    private PhysicalPlan hashJoinExec(boolean unique, List<long[]> probeKeyCols, List<long[]> buildKeyCols, List<long[]> buildValueCols) {
        var blockFactory = TestBlockFactory.getNonBreakingInstance();

        List<Attribute> buildKeyAttrs = new ArrayList<>();
        for (int c = 0; c < buildKeyCols.size(); c++) {
            buildKeyAttrs.add(new ReferenceAttribute(Source.EMPTY, "k" + c, DataType.LONG));
        }
        List<Attribute> buildValueAttrs = new ArrayList<>();
        for (int c = 0; c < buildValueCols.size(); c++) {
            buildValueAttrs.add(new ReferenceAttribute(Source.EMPTY, "v" + c, DataType.LONG));
        }
        List<Block> buildBlocks = new ArrayList<>();
        for (long[] col : buildKeyCols) {
            buildBlocks.add(blockFactory.newLongArrayVector(col, col.length).asBlock());
        }
        for (long[] col : buildValueCols) {
            buildBlocks.add(blockFactory.newLongArrayVector(col, col.length).asBlock());
        }
        List<Attribute> buildOutput = new ArrayList<>(buildKeyAttrs);
        buildOutput.addAll(buildValueAttrs);
        LocalRelation build = new LocalRelation(Source.EMPTY, buildOutput, LocalSupplier.of(new Page(buildBlocks.toArray(new Block[0]))));

        List<Attribute> probeKeyAttrs = new ArrayList<>();
        for (int c = 0; c < probeKeyCols.size(); c++) {
            probeKeyAttrs.add(new ReferenceAttribute(Source.EMPTY, "k" + c, DataType.LONG));
        }
        List<Block> probeBlocks = new ArrayList<>();
        for (long[] col : probeKeyCols) {
            probeBlocks.add(blockFactory.newLongArrayVector(col, col.length).asBlock());
        }
        LocalRelation probe = new LocalRelation(Source.EMPTY, probeKeyAttrs, LocalSupplier.of(new Page(probeBlocks.toArray(new Block[0]))));

        return hashJoinPhysical(unique, probe, build, probeKeyAttrs, buildKeyAttrs, buildValueAttrs);
    }

    private static PhysicalPlan hashJoinPhysical(
        boolean unique,
        LocalRelation probe,
        LocalRelation build,
        List<Attribute> probeKeyAttrs,
        List<Attribute> buildKeyAttrs,
        List<Attribute> buildValueAttrs
    ) {
        HashJoin.Kind kind = unique ? HashJoin.Kind.PROMQL_ONE_TO_ONE : HashJoin.Kind.PROMQL_MANY_TO_ONE;
        return mapHashJoin(new HashJoin(Source.EMPTY, probe, build, probeKeyAttrs, buildKeyAttrs, buildValueAttrs, kind));
    }

    private LocalExecutionPlanner.LocalExecutionPlan planHashJoin(PhysicalPlan hashJoin) throws IOException {
        return planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            hashJoin,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
    }

    /**
     * Classes of the intermediate operator factories for the Mapper-shaped HashJoin physical plan.
     */
    private List<Class<?>> planHashJoinFactories(boolean unique) throws IOException {
        return operatorFactoryClasses(
            hashJoinExec(unique, new long[] { 10, 20, 10 }, new long[] { 10, 20, 30 }, new long[] { 100, 200, 300 })
        );
    }

    /**
     * Classes of the intermediate operator factories that a HashJoin physical plan is planned into.
     */
    private List<Class<?>> operatorFactoryClasses(PhysicalPlan hashJoin) throws IOException {
        List<Class<?>> factories = new ArrayList<>();
        for (var factory : planHashJoin(hashJoin).driverFactories.get(0)
            .driverSupplier()
            .physicalOperation().intermediateOperatorFactories) {
            factories.add(factory.getClass());
        }
        return factories;
    }

    /**
     * Plans then runs a Mapper-shaped HashJoin physical plan end to end.
     */
    private List<Page> runHashJoin(PhysicalPlan hashJoin) throws IOException {
        return runPlanned(planHashJoin(hashJoin).driverFactories.get(0).driverSupplier().physicalOperation());
    }

    private void assertHashJoinOutput(List<Page> results, List<Long> expectedKeys, List<Long> expectedValues) {
        List<Long> values = new ArrayList<>();
        List<Long> keys = new ArrayList<>();
        for (Page page : results) {
            LongBlock keyBlock = page.getBlock(0);
            LongBlock valueBlock = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                values.add(valueBlock.getLong(valueBlock.getFirstValueIndex(p)));
                keys.add(keyBlock.getLong(keyBlock.getFirstValueIndex(p)));
            }
        }
        assertThat(values, equalTo(expectedValues));
        assertThat(keys, equalTo(expectedKeys));
    }

    /**
     * Asserts the full output rows of a Mapper-shaped HashJoin plan whose output is entirely {@code LONG}
     * columns, in HashJoin.output() order (left join keys, then added build columns).
     */
    private void assertHashJoinRows(List<Page> results, List<List<Long>> expectedRows) {
        assertThat(longRows(results), equalTo(expectedRows));
    }

    /**
     * Aliases of one {@code Eval} that read aliases defined earlier in the same {@code Eval} (a chain, an alias reading
     * only the input between them, one reading two earlier ones, a bare copy of an earlier one, and a last one named like
     * the input column) read the right channels.
     */
    public void testEvalAliasesReadingEarlierAliases() throws IOException {
        ReferenceAttribute x = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        Alias a = new Alias(Source.EMPTY, "a", add(x, literal(1)));
        Alias b = new Alias(Source.EMPTY, "b", add(a.toAttribute(), literal(10)));
        Alias c = new Alias(Source.EMPTY, "c", add(x, literal(100)));
        Alias d = new Alias(Source.EMPTY, "d", add(b.toAttribute(), c.toAttribute()));
        Alias copy = new Alias(Source.EMPTY, "copy", d.toAttribute());
        Alias shadow = new Alias(Source.EMPTY, "x", add(copy.toAttribute(), literal(1000)));
        List<Alias> aliases = List.of(a, b, c, d, copy, shadow);
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        Page input = new Page(blockFactory.newLongArrayVector(new long[] { 1, 2, 3 }, 3).asBlock());

        var operation = planEval(List.of(x), input, aliases);
        // Independent aliases are batched into one operator; a new one starts each time an alias reads an earlier one in
        // the same EVAL. Here the runs are [a], [b, c], [d], [copy], [shadow] (b reads a, d reads b and c, copy reads d,
        // shadow reads copy), so five operators rather than one per alias.
        assertThat(operation.intermediateOperatorFactories, hasSize(5));
        assertThat(operation.layout().numberOfChannels(), equalTo(1 + aliases.size()));
        assertThat(operation.layout().get(x.id()).channel(), equalTo(0));
        for (int i = 0; i < aliases.size(); i++) {
            assertThat(operation.layout().get(aliases.get(i).id()).channel(), equalTo(1 + i));
        }

        List<List<Long>> rows = new ArrayList<>();
        for (long v : new long[] { 1, 2, 3 }) {
            long av = v + 1;
            long bv = av + 10;
            long cv = v + 100;
            long dv = bv + cv;
            rows.add(List.of(v, av, bv, cv, dv, dv, dv + 1000));
        }
        assertThat(longRows(runPlanned(operation)), equalTo(rows));
    }

    /**
     * Simulating a {@code FILLNULL <value> ON *} command: many aliases that each read only their own input column.
     * EVAL f1 = COALESCE(f1, -1), f2 = COALESCE(f2, -1), f3 = COALESCE(f3, -1).....
     */
    public void testEvalManyAliasesReadingOnlyInputs() throws IOException {
        int columns = between(50, 200);
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        List<Attribute> inputs = new ArrayList<>(columns);
        List<Alias> aliases = new ArrayList<>(columns);
        Block[] blocks = new Block[columns];
        for (int i = 0; i < columns; i++) {
            ReferenceAttribute f = new ReferenceAttribute(Source.EMPTY, "f" + i, DataType.LONG);
            inputs.add(f);
            aliases.add(new Alias(Source.EMPTY, "f" + i, new Coalesce(Source.EMPTY, f, List.of(literal(-1)))));
            try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(3)) {
                blocks[i] = builder.appendLong(i).appendNull().appendLong(2L * i).build();
            }
        }

        var operation = planEval(inputs, new Page(blocks), aliases);
        // Every alias reads only its own input column, so they are all mutually independent and batch into a single
        // operator (this is the FILLNULL <value> ON * shape the batching targets).
        assertThat(operation.intermediateOperatorFactories, hasSize(1));
        // EVAL never overwrites a channel; it always adds a new one, and the old column is only hidden later by a projection
        // thus the twice the number of channels here at this point
        assertThat(operation.layout().numberOfChannels(), equalTo(2 * columns));
        for (int i = 0; i < columns; i++) {
            assertThat(operation.layout().get(aliases.get(i).id()).channel(), equalTo(columns + i));
        }

        List<List<Long>> rows = longRows(runPlanned(operation));
        assertThat(rows, hasSize(3));
        for (int i = 0; i < columns; i++) {
            assertThat(rows.get(0).get(columns + i), equalTo((long) i));
            assertThat(rows.get(1).get(columns + i), equalTo(-1L));
            assertThat(rows.get(2).get(columns + i), equalTo(2L * i));
        }
    }

    public void testScorePredicateInFilterSeesItsSearchScore() throws IOException {
        double foxScore = matchScore("fox", "quick fox");
        assertThat(foxScore, greaterThan(0.0));
        Expression condition = new And(
            Source.EMPTY,
            runtimeMatch("fox"),
            greaterThanOf(SCORE, new Literal(Source.EMPTY, foxScore / 2, DataType.DOUBLE))
        );
        List<Double> scores = scoresAfterFilter(condition, "quick fox", "lazy dog");
        // Only the row matching "fox" passes, with the search's score rather than the 0.0 from before it.
        assertThat(scores, contains(foxScore));
    }

    public void testScorePredicateInOrSeesOtherSearchScore() throws IOException {
        double foxScore = matchScore("fox", "quick fox");
        assertThat(foxScore, greaterThan(0.0));
        Expression scoreInOr = new Or(
            Source.EMPTY,
            runtimeMatch("dog"),
            greaterThanOf(SCORE, new Literal(Source.EMPTY, foxScore / 2, DataType.DOUBLE))
        );
        List<Double> scores = scoresAfterFilter(new And(Source.EMPTY, runtimeMatch("fox"), scoreInOr), "quick fox", "lazy dog", "fox dog");
        // "quick fox" passes on the score of the "fox" match, rather than the 0.0 from before it, and "fox dog" scores both.
        assertThat(scores, contains(foxScore, matchScore("fox", "fox dog") + matchScore("dog", "fox dog")));
    }

    public void testConditionWithoutSearchBeforeScorePredicateIsNotScored() throws IOException {
        Expression scoreInOr = new Or(
            Source.EMPTY,
            runtimeMatch("fox"),
            greaterThanOf(SCORE, new Literal(Source.EMPTY, 0.5, DataType.DOUBLE))
        );
        var operation = planFilter(new And(Source.EMPTY, new IsNotNull(Source.EMPTY, CONTENT), scoreInOr), "quick fox");
        // IS NOT NULL holds no search, so it is filtered without a scorer, and only the conjunct holding the match is scored.
        assertThat(
            operation.intermediateOperatorFactories.stream().map(Object::getClass).toList(),
            contains(
                FilterOperator.FilterOperatorFactory.class,
                FilterOperator.FilterOperatorFactory.class,
                ScoreOperator.ScoreOperatorFactory.class
            )
        );
    }

    private static final ReferenceAttribute CONTENT = new ReferenceAttribute(Source.EMPTY, "content", DataType.TEXT);
    private static final MetadataAttribute SCORE = new MetadataAttribute(Source.EMPTY, MetadataAttribute.SCORE, DataType.DOUBLE, false);

    private static Match runtimeMatch(String query) {
        Match match = new Match(Source.EMPTY, CONTENT, Literal.keyword(Source.EMPTY, query), null);
        assertTrue(match.isRuntimeSearch());
        return match;
    }

    /** The score a runtime match on {@code query} gives a row of {@code content}. */
    private double matchScore(String query, String content) throws IOException {
        List<Double> scores = scoresAfterFilter(runtimeMatch(query), content);
        assertThat(scores, hasSize(1));
        return scores.get(0);
    }

    /** The {@code _score} of each row of {@code contents}, all starting at 0.0, that passes a filter on {@code condition}. */
    private List<Double> scoresAfterFilter(Expression condition, String... contents) throws IOException {
        List<Double> scores = new ArrayList<>();
        for (Page page : runPlanned(planFilter(condition, contents))) {
            DoubleBlock scoreBlock = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                scores.add(scoreBlock.getDouble(scoreBlock.getFirstValueIndex(p)));
            }
        }
        return scores;
    }

    /** Plans a filter on {@code condition} over a row for each of {@code contents}, each with a {@code _score} of 0.0. */
    private LocalExecutionPlanner.PhysicalOperation planFilter(Expression condition, String... contents) throws IOException {
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        Block contentBlock;
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(contents.length)) {
            for (String content : contents) {
                builder.appendBytesRef(new BytesRef(content));
            }
            contentBlock = builder.build();
        }
        Page input = new Page(contentBlock, blockFactory.newDoubleArrayVector(new double[contents.length], contents.length).asBlock());
        PhysicalPlan plan = new FilterExec(
            Source.EMPTY,
            new LocalSourceExec(Source.EMPTY, List.of(CONTENT, SCORE), LocalSupplier.of(input)),
            condition
        );

        return planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            plan,
            EmptyIndexedByShardId.instance(),
            false
        ).driverFactories.get(0).driverSupplier().physicalOperation();
    }

    private Add add(Expression left, Expression right) {
        return new Add(Source.EMPTY, left, right, config());
    }

    private static Literal literal(long value) {
        return new Literal(Source.EMPTY, value, DataType.LONG);
    }

    private LocalExecutionPlanner.PhysicalOperation planEval(List<Attribute> inputs, Page input, List<Alias> aliases) throws IOException {
        PhysicalPlan plan = new EvalExec(Source.EMPTY, new LocalSourceExec(Source.EMPTY, inputs, LocalSupplier.of(input)), aliases);
        return planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            plan,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        ).driverFactories.get(0).driverSupplier().physicalOperation();
    }

    private static List<Page> runPlanned(LocalExecutionPlanner.PhysicalOperation operation) {
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        return runPlanned(operation, new DriverContext(blockFactory.bigArrays(), blockFactory, null));
    }

    private static List<Page> runPlanned(LocalExecutionPlanner.PhysicalOperation operation, DriverContext driverContext) {
        var runner = new TestDriverRunner().builder(driverContext);
        runner.input(operation.sourceOperatorFactory.get(driverContext));
        return runner.run(operation.intermediateOperatorFactories.toArray(new Operator.OperatorFactory[0]));
    }

    /** Every row of {@code pages} as a list of its {@code long} values, {@code null} where the position is null. */
    private static List<List<Long>> longRows(List<Page> pages) {
        List<List<Long>> rows = new ArrayList<>();
        for (Page page : pages) {
            for (int p = 0; p < page.getPositionCount(); p++) {
                List<Long> row = new ArrayList<>();
                for (int b = 0; b < page.getBlockCount(); b++) {
                    LongBlock block = page.getBlock(b);
                    row.add(block.isNull(p) ? null : block.getLong(block.getFirstValueIndex(p)));
                }
                rows.add(row);
            }
        }
        return rows;
    }

    /** Only membership in the selected project determines the parent data stream, regardless of the index name. */
    public void testResolveDataStreamName() {
        List<String> backingNames = List.of(
            "custom-backing-index",
            ".ds-misleading-name-2024.01.15-000001",
            "partial-.ds-metrics-2024.01.15-000002",
            "restored-.ds-metrics-2024.01.15-000003",
            "shrink-abc123-.ds-metrics-2024.01.15-000004",
            "downsample-1h-.ds-metrics-2024.01.15-000005",
            "partial-restored-shrink-abc123-downsample-1h-.ds-metrics-2024.01.15-000006"
        );
        List<Index> backingIndices = new ArrayList<>();
        var builder = ProjectMetadata.builder(randomProjectIdOrDefault());
        for (String name : backingNames) {
            var index = IndexMetadata.builder(name)
                .settings(settings(IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_HIDDEN, true))
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build();
            builder.put(index, false);
            backingIndices.add(index.getIndex());
        }
        String standaloneIndex = "partial-.ds-metrics-2024.01.15-000007";
        builder.put(
            IndexMetadata.builder(standaloneIndex).settings(settings(IndexVersion.current())).numberOfShards(1).numberOfReplicas(0)
        );
        builder.put(DataStreamTestHelper.newInstance("metrics", backingIndices));
        ProjectMetadata metadata = builder.build();
        for (String prefix : List.of("", "remote:")) {
            for (String name : backingNames) {
                assertThat(LocalExecutionPlanner.resolveDataStreamName(metadata, prefix + name), equalTo(prefix + "metrics"));
            }
            assertNull(LocalExecutionPlanner.resolveDataStreamName(metadata, prefix + standaloneIndex));
            String missingIndex = prefix + ".ds-deleted-2024.01.15-000001";
            assertNull(LocalExecutionPlanner.resolveDataStreamName(metadata, missingIndex));
            assertNull(
                LocalExecutionPlanner.resolveDataStreamName(
                    ProjectMetadata.builder(randomProjectIdOrDefault()).build(),
                    prefix + backingNames.getFirst()
                )
            );
        }
    }

    public void testUnsetDenseVectorBatchSizeResolvesToTheEndpointSizeForEisJina() throws IOException {
        assertDenseVectorBatchSize(DenseVector.EIS_JINA_V5_INFERENCE_ID, null, DenseVector.EIS_JINA_V5_MAX_BATCH_SIZE);
    }

    public void testUnsetDenseVectorBatchSizeResolvesToTheEndpointSizeForTheDefaultEndpoint() throws IOException {
        assertDenseVectorBatchSize(DenseVector.DEFAULT_INFERENCE_ID, null, DenseVector.DEFAULT_INFERENCE_ID_MAX_BATCH_SIZE);
    }

    public void testUnsetDenseVectorBatchSizeResolvesToTheUnnamedSizeForAUserEndpoint() throws IOException {
        assertDenseVectorBatchSize("my-own-embedding-endpoint", null, DenseVector.UNNAMED_ENDPOINT_BATCH_SIZE);
    }

    public void testConfiguredDenseVectorBatchSizeIsUsedForAUserEndpoint() throws IOException {
        int configured = between(1, InferenceSettings.DENSE_VECTOR_MAX_BATCH_SIZE);
        assertDenseVectorBatchSize("my-own-embedding-endpoint", configured, configured);
    }

    /** A configured size is used even where it exceeds what {@link DenseVector#defaultBatchSizeFor} would have chosen. */
    public void testConfiguredDenseVectorBatchSizeOverridesTheEndpointSize() throws IOException {
        int configured = DenseVector.EIS_JINA_V5_MAX_BATCH_SIZE + between(1, 100);
        assertDenseVectorBatchSize(DenseVector.EIS_JINA_V5_INFERENCE_ID, configured, configured);
    }

    public void testConfiguredDenseVectorBatchSizeBelowTheEndpointSizeIsUsed() throws IOException {
        assertDenseVectorBatchSize(DenseVector.EIS_JINA_V5_INFERENCE_ID, 4, 4);
    }

    public void testDenseVectorEmbeddingUsesInternalIngestInputType() throws IOException {
        EmbeddingOperator.Factory embedding = (EmbeddingOperator.Factory) denseVectorOperatorFactory(
            "my-own-embedding-endpoint",
            null,
            TaskType.EMBEDDING
        );
        assertThat(embedding.inputType(), equalTo(InputType.INTERNAL_INGEST));
    }

    /**
     * Plans a DENSE_VECTOR over a single keyword column and asserts the batch size the embedding operator is built with, reading
     * it off the operator rather than recomputing it here. A null {@code configuredBatchSize} leaves the setting unset.
     */
    private void assertDenseVectorBatchSize(String inferenceId, Integer configuredBatchSize, int expectedBatchSize) throws IOException {
        TextEmbeddingOperator.Factory embedding = (TextEmbeddingOperator.Factory) denseVectorOperatorFactory(
            inferenceId,
            configuredBatchSize,
            TaskType.TEXT_EMBEDDING
        );
        assertThat(embedding.inferenceId(), equalTo(inferenceId));
        assertThat(embedding.batchSize(), equalTo(expectedBatchSize));
        assertThat(embedding.inputType(), equalTo(InputType.INTERNAL_INGEST));
    }

    private Operator.OperatorFactory denseVectorOperatorFactory(String inferenceId, Integer configuredBatchSize, TaskType endpointTaskType)
        throws IOException {
        ReferenceAttribute input = new ReferenceAttribute(Source.EMPTY, "input", DataType.KEYWORD);
        ReferenceAttribute generated = new ReferenceAttribute(Source.EMPTY, "input_dense_vector", DataType.DENSE_VECTOR);
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        LocalSourceExec source = new LocalSourceExec(
            Source.EMPTY,
            List.of(input),
            LocalSupplier.of(new Page(blockFactory.newConstantBytesRefBlockWith(new BytesRef("a book title"), 1)))
        );
        DenseVectorExec denseVector = new DenseVectorExec(
            Source.EMPTY,
            source,
            Literal.keyword(Source.EMPTY, inferenceId),
            List.of(input),
            List.of(generated),
            null,
            org.elasticsearch.inference.DataType.TEXT,
            endpointTaskType
        );

        LocalExecutionPlanner.LocalExecutionPlan plan = planner(null, true, inferenceService(configuredBatchSize)).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            denseVector,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );

        List<Operator.OperatorFactory> factories = plan.driverFactories.get(0)
            .driverSupplier()
            .physicalOperation().intermediateOperatorFactories;
        Class<?> expectedFactory = endpointTaskType == TaskType.EMBEDDING
            ? EmbeddingOperator.Factory.class
            : TextEmbeddingOperator.Factory.class;
        return factories.stream()
            .filter(expectedFactory::isInstance)
            .findFirst()
            .orElseThrow(() -> new AssertionError("no embedding operator factory in " + factories));
    }

    /**
     * An {@link InferenceService} carrying the given dense vector batch size, or none when {@code denseVectorBatchSize} is null.
     * {@link Client} and {@link ClusterService} are mocked because planning reads nothing from them beyond
     * {@link InferenceService#inferenceSettings()}; standing either up for real would pull in a transport and a cluster state this
     * test never touches.
     */
    private InferenceService inferenceService(Integer denseVectorBatchSize) {
        Settings.Builder builder = Settings.builder();
        if (denseVectorBatchSize != null) {
            builder.put(InferenceSettings.DENSE_VECTOR_BATCH_SIZE_SETTING.getKey(), denseVectorBatchSize);
        }
        Settings inferenceSettings = builder.build();
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getSettings()).thenReturn(inferenceSettings);
        when(clusterService.getClusterSettings()).thenReturn(
            new ClusterSettings(inferenceSettings, new HashSet<>(InferenceSettings.getSettings()))
        );
        return new InferenceService(mock(Client.class), clusterService);
    }

    private void assertRegisteredDatasetRefusedForNonFileSourceType(OperatorFactoryRegistry operatorFactoryRegistry, String sourceType)
        throws IOException {
        List<Attribute> attrs = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/data/*.parquet",
            sourceType,
            attrs,
            Map.of("endpoint", "https://s3.example"),
            Map.of(),
            null,
            10
        ).withDatasetName("logs");

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> planner(operatorFactoryRegistry, true, null).plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                exec,
                EmptyIndexedByShardId.instance(),
                randomBoolean()
            )
        );
        assertThat(e.getMessage(), equalTo("external dataset [logs] cannot be read through non-file source type [" + sourceType + "]"));
    }

    /**
     * The TopN of a coordinator keeps documents that left their nodes, whose pages each number their origins in their own
     * way, so the fetch runtime gives it the encoder for detached documents. Planners without it keep documents of their
     * own node, pinned by the shard contexts of the plan.
     */
    public void testCoordinatorTopNKeepsDetachedDocuments() throws IOException {
        Attribute doc = new FieldAttribute(Source.EMPTY, null, null, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
        FieldAttribute ts = new FieldAttribute(
            Source.EMPTY,
            "ts",
            new EsField("ts", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        PhysicalPlan topN = new TopNExec(
            Source.EMPTY,
            new ExchangeSourceExec(Source.EMPTY, List.of(doc, ts), false),
            List.of(new Order(Source.EMPTY, ts, Order.OrderDirection.ASC, Order.NullsPosition.LAST)),
            new Literal(Source.EMPTY, 10, DataType.INTEGER),
            64
        );
        FetchOperatorProvider provider = new FetchOperatorProvider() {
            @Override
            public Operator.OperatorFactory fetchOperator(FetchExec exec, int docChannel) {
                throw new AssertionError("no fetch to plan");
            }

            @Override
            public boolean receivesDetachedDocuments() {
                return true;
            }
        };
        Supplier<ExchangeSource> neverCalled = () -> { throw new AssertionError("planning doesn't open the exchange"); };

        DocVectorEncoder coordinator = docEncoder(planner(null, true, null, neverCalled, provider), topN);
        assertThat(coordinator, sameInstance(DocVectorEncoder.detached()));
        DocVectorEncoder dataNode = docEncoder(planner(null, true, null, neverCalled), topN);
        assertThat(dataNode.refCounteds(), sameInstance(ConstantShardContextIndexedByShardId.INSTANCE));
    }

    /**
     * {@link PlannerSettings#WIDE_ROW_PAGE_SIZE} applies only to the Lucene source. TopN output keeps the target page size.
     */
    public void testTopNOutputIgnoresWideRowPageSize() throws IOException {
        Attribute doc = new FieldAttribute(Source.EMPTY, null, null, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
        FieldAttribute ts = new FieldAttribute(
            Source.EMPTY,
            "ts",
            new EsField("ts", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        // Wide enough to get MIN_TARGET_PAGE_SIZE rows by target size, narrow enough that the jumbo size allows more
        int estimatedRowSize = between(SourceOperator.TARGET_PAGE_SIZE / SourceOperator.MIN_TARGET_PAGE_SIZE, 20_000);
        PhysicalPlan topN = new TopNExec(
            Source.EMPTY,
            new ExchangeSourceExec(Source.EMPTY, List.of(doc, ts), false),
            List.of(new Order(Source.EMPTY, ts, Order.OrderDirection.ASC, Order.NullsPosition.LAST)),
            new Literal(Source.EMPTY, 10, DataType.INTEGER),
            estimatedRowSize
        );
        Supplier<ExchangeSource> neverCalled = () -> { throw new AssertionError("planning doesn't open the exchange"); };
        LocalExecutionPlanner.LocalExecutionPlan plan = planner(null, true, null, neverCalled).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS.wideRowPageSize(between(SourceOperator.MIN_TARGET_PAGE_SIZE + 1, 10_000)),
            topN,
            ConstantShardContextIndexedByShardId.INSTANCE,
            false
        );
        TopNOperator.TopNOperatorFactory topNFactory = (TopNOperator.TopNOperatorFactory) plan.driverFactories.get(0)
            .driverSupplier()
            .physicalOperation().intermediateOperatorFactories.get(0);
        assertThat(topNFactory.maxPageRows(), equalTo(SourceOperator.MIN_TARGET_PAGE_SIZE));
    }

    private static DocVectorEncoder docEncoder(LocalExecutionPlanner planner, PhysicalPlan topN) {
        LocalExecutionPlanner.LocalExecutionPlan plan = planner.plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            topN,
            ConstantShardContextIndexedByShardId.INSTANCE,
            false
        );
        List<Operator.OperatorFactory> operators = plan.driverFactories.get(0)
            .driverSupplier()
            .physicalOperation().intermediateOperatorFactories;
        TopNOperator.TopNOperatorFactory topNFactory = (TopNOperator.TopNOperatorFactory) operators.get(0);
        assertThat(topNFactory.elementTypes().get(0), equalTo(ElementType.DOC));
        return as(topNFactory.encoders().get(0), DocVectorEncoder.class);
    }

    /**
     * The coordinator appends the fetched columns after the columns of the cut. The planner hands the runtime the
     * channel of the documents.
     */
    public void testFetchAppendsTheFetchedColumns() throws IOException {
        Attribute doc = new FieldAttribute(Source.EMPTY, null, null, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
        FieldAttribute ts = new FieldAttribute(
            Source.EMPTY,
            "ts",
            new EsField("ts", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        FieldAttribute message = new FieldAttribute(
            Source.EMPTY,
            "message",
            new EsField("message", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        FieldAttribute location = new FieldAttribute(
            Source.EMPTY,
            "location",
            new EsField("location", DataType.GEO_POINT, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        FetchExec fetch = new FetchExec(
            Source.EMPTY,
            new ExchangeSourceExec(Source.EMPTY, List.of(ts, doc), false),
            doc,
            List.of(message, location),
            "test",
            Map.of("", List.of("test")),
            64
        );

        AtomicReference<Integer> docChannel = new AtomicReference<>();
        Operator.OperatorFactory fetchOperator = new Operator.OperatorFactory() {
            @Override
            public Operator get(DriverContext driverContext) {
                throw new AssertionError("planning doesn't build operators");
            }

            @Override
            public String describe() {
                return "fetch";
            }
        };
        FetchOperatorProvider provider = (exec, channel) -> {
            assertThat(exec, sameInstance(fetch));
            docChannel.set(channel);
            return fetchOperator;
        };
        Supplier<ExchangeSource> neverCalled = () -> { throw new AssertionError("planning doesn't open the exchange"); };
        LocalExecutionPlanner.LocalExecutionPlan plan = planner(null, true, null, neverCalled, provider).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            fetch,
            ConstantShardContextIndexedByShardId.INSTANCE,
            false
        );

        LocalExecutionPlanner.PhysicalOperation operation = plan.driverFactories.get(0).driverSupplier().physicalOperation();
        assertThat(operation.intermediateOperatorFactories, equalTo(List.of(fetchOperator)));
        assertThat(docChannel.get(), equalTo(1));
        assertThat(operation.layout.get(ts.id()).channel(), equalTo(0));
        assertThat(operation.layout.get(doc.id()).channel(), equalTo(1));
        assertThat(operation.layout.get(message.id()).channel(), equalTo(2));
        assertThat(operation.layout.get(location.id()).channel(), equalTo(3));
    }

    /**
     * Planners built without the runtime of the fetch phase refuse to plan it rather than drop the fetched columns.
     */
    public void testFetchNeedsTheRuntime() throws IOException {
        Attribute doc = new FieldAttribute(Source.EMPTY, null, null, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
        FieldAttribute message = new FieldAttribute(
            Source.EMPTY,
            "message",
            new EsField("message", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        FetchExec fetch = new FetchExec(
            Source.EMPTY,
            new ExchangeSourceExec(Source.EMPTY, List.of(doc), false),
            doc,
            List.of(message),
            "test",
            Map.of("", List.of("test")),
            64
        );
        Supplier<ExchangeSource> neverCalled = () -> { throw new AssertionError("planning doesn't open the exchange"); };
        LocalExecutionPlanner planner = planner(null, true, null, neverCalled);
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> planner.plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                fetch,
                ConstantShardContextIndexedByShardId.INSTANCE,
                false
            )
        );
        assertThat(e.getMessage(), equalTo("this planner can't plan the fetch phase"));
    }

    /**
     * A fetch without its documents in the input is a planner bug. Planning fails instead of reading another column.
     */
    public void testFetchNeedsDocumentsInItsInput() throws IOException {
        Attribute doc = new FieldAttribute(Source.EMPTY, null, null, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
        FieldAttribute ts = new FieldAttribute(
            Source.EMPTY,
            "ts",
            new EsField("ts", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        FieldAttribute message = new FieldAttribute(
            Source.EMPTY,
            "message",
            new EsField("message", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        FetchExec fetch = new FetchExec(
            Source.EMPTY,
            new ExchangeSourceExec(Source.EMPTY, List.of(ts), false),
            doc,
            List.of(message),
            "test",
            Map.of("", List.of("test")),
            64
        );
        FetchOperatorProvider provider = (exec, channel) -> { throw new AssertionError("planning stops before the operator"); };
        Supplier<ExchangeSource> neverCalled = () -> { throw new AssertionError("planning doesn't open the exchange"); };
        LocalExecutionPlanner planner = planner(null, true, null, neverCalled, provider);
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> planner.plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                fetch,
                ConstantShardContextIndexedByShardId.INSTANCE,
                false
            )
        );
        assertThat(e.getMessage(), containsString("fetch reads documents from [_doc"));
        assertThat(e.getMessage(), containsString("but the input has null"));
    }

    private LocalExecutionPlanner planner() throws IOException {
        return planner(null);
    }

    private LocalExecutionPlanner planner(OperatorFactoryRegistry operatorFactoryRegistry) throws IOException {
        return planner(operatorFactoryRegistry, true);
    }

    private LocalExecutionPlanner planner(OperatorFactoryRegistry operatorFactoryRegistry, boolean federationEnabled) throws IOException {
        return planner(operatorFactoryRegistry, federationEnabled, null);
    }

    private LocalExecutionPlanner planner(
        OperatorFactoryRegistry operatorFactoryRegistry,
        boolean federationEnabled,
        InferenceService inferenceService
    ) throws IOException {
        return planner(operatorFactoryRegistry, federationEnabled, inferenceService, LocalExecutionPlanner.ExternalComputeContext.NONE);
    }

    private LocalExecutionPlanner planner(
        OperatorFactoryRegistry operatorFactoryRegistry,
        Settings extraNodeSettings,
        QueryPragmas queryPragmas
    ) throws IOException {
        return planner(
            operatorFactoryRegistry,
            true,
            null,
            null,
            FetchOperatorProvider.UNSUPPORTED,
            LocalExecutionPlanner.ExternalComputeContext.NONE,
            extraNodeSettings,
            config(queryPragmas),
            null
        );
    }

    private LocalExecutionPlanner planner(
        OperatorFactoryRegistry operatorFactoryRegistry,
        boolean federationEnabled,
        InferenceService inferenceService,
        LocalExecutionPlanner.ExternalComputeContext externalCompute
    ) throws IOException {
        return planner(
            operatorFactoryRegistry,
            federationEnabled,
            inferenceService,
            null,
            FetchOperatorProvider.UNSUPPORTED,
            externalCompute,
            Settings.EMPTY,
            config(),
            null
        );
    }

    /**
     * @param exchangeSourceSupplier needed to plan an {@link ExchangeSourceExec}. Planning never calls it.
     */
    private LocalExecutionPlanner planner(
        OperatorFactoryRegistry operatorFactoryRegistry,
        boolean federationEnabled,
        InferenceService inferenceService,
        Supplier<ExchangeSource> exchangeSourceSupplier
    ) throws IOException {
        return planner(
            operatorFactoryRegistry,
            federationEnabled,
            inferenceService,
            exchangeSourceSupplier,
            FetchOperatorProvider.UNSUPPORTED
        );
    }

    private LocalExecutionPlanner planner(
        OperatorFactoryRegistry operatorFactoryRegistry,
        boolean federationEnabled,
        InferenceService inferenceService,
        Supplier<ExchangeSource> exchangeSourceSupplier,
        FetchOperatorProvider fetchOperators
    ) throws IOException {
        return planner(
            operatorFactoryRegistry,
            federationEnabled,
            inferenceService,
            exchangeSourceSupplier,
            fetchOperators,
            LocalExecutionPlanner.ExternalComputeContext.NONE,
            Settings.EMPTY,
            config(),
            null
        );
    }

    private LocalExecutionPlanner planner(
        OperatorFactoryRegistry operatorFactoryRegistry,
        boolean federationEnabled,
        InferenceService inferenceService,
        Supplier<ExchangeSource> exchangeSourceSupplier,
        FetchOperatorProvider fetchOperators,
        LocalExecutionPlanner.ExternalComputeContext externalCompute,
        Settings extraNodeSettings,
        Configuration configuration,
        EsqlExecutionInfo executionInfo
    ) throws IOException {
        List<EsPhysicalOperationProviders.ShardContext> shardContexts = createShardContexts();
        return new LocalExecutionPlanner(
            "test",
            "",
            null,
            BigArrays.NON_RECYCLING_INSTANCE,
            TestBlockFactory.getNonBreakingInstance(),
            Settings.builder()
                .put(ClusterName.CLUSTER_NAME_SETTING.getKey(), "dev-cluster")
                .put(Node.NODE_NAME_SETTING.getKey(), "node-1")
                // several tests here plan an ExternalSourceExec, which the federation gate refuses unless it is enabled
                .put(Federation.FEDERATION_ENABLED.getKey(), federationEnabled)
                .put(extraNodeSettings)
                .build(),
            configuration,
            exchangeSourceSupplier,
            null,
            null,
            null,
            inferenceService,
            null,
            null,
            null,
            ProjectMetadata.builder(randomProjectIdOrDefault()).build(),
            esPhysicalOperationProviders(shardContexts),
            operatorFactoryRegistry,
            fetchOperators,
            null, // parallelWorkerExecutor - not needed for these tests
            0,    // esqlWorkerPoolSize - not needed for these tests
            MatcherWatchdog.noop(),
            TransportVersion.current(),
            null, // client - not needed for these tests
            externalCompute,
            null, // escfBulkService - not needed for these tests
            () -> false,
            executionInfo
        );
    }

    public void testEqlSourceLeavesOutTheRemoteClustersSkippedWhilePlanning() throws IOException {
        EsqlExecutionInfo executionInfo = eqlExecutionInfo("remote1", "remote2");
        skipCluster(executionInfo, "remote1");
        EqlSourceOperator.Factory factory = planEqlSource("logs,remote*:logs", executionInfo, Settings.EMPTY);
        assertThat(factory.request().indices(), arrayContaining("logs", "remote*:logs", "-remote1:*"));
        assertThat(factory.request().originalIndices(), arrayContaining("logs", "remote*:logs", "-remote1:*"));
        assertThat(factory.searchedClusters(), equalTo(Set.of("", "remote2")));

        skipCluster(executionInfo, "remote2");
        EqlSourceOperator.Factory nothingLeft = planEqlSource("remote*:logs", executionInfo, Settings.EMPTY);
        assertThat(nothingLeft.request(), nullValue());
        assertThat(nothingLeft.searchedClusters(), empty());

        Settings crossProject = Settings.builder().put("serverless.cross_project.enabled", true).build();
        EqlSourceOperator.Factory notNarrowed = planEqlSource("remote*:logs", executionInfo, crossProject);
        assertThat(notNarrowed.request().indices(), arrayContaining("remote*:logs"));
        assertThat(notNarrowed.searchedClusters(), empty());
    }

    public void testEqlSourcePagesAreBoundedByRowsAndBytes() throws IOException {
        List<Attribute> output = List.of(fieldAttribute("name", DataType.KEYWORD), fieldAttribute("pid", DataType.LONG));
        EsqlExecutionInfo executionInfo = eqlExecutionInfo();
        EqlSourceOperator.Factory factory = planEqlSource("logs", output, pragmas, executionInfo, Settings.EMPTY);
        int rowSize = DataType.KEYWORD.estimatedSize() + DataType.LONG.estimatedSize();
        assertThat(factory.maxPageRows(), equalTo(Operator.TARGET_PAGE_SIZE / rowSize));
        assertThat(factory.maxPageBytes(), equalTo(PlannerSettings.DEFAULTS.valuesLoadingJumboSize().getBytes()));

        int pageSize = between(1, 100);
        QueryPragmas pagePragma = new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), pageSize).build());
        assertThat(planEqlSource("logs", output, pagePragma, executionInfo, Settings.EMPTY).maxPageRows(), equalTo(pageSize));
    }

    public void testExternalTopNDisablesThresholdWhenSortColumnHasReconciliationCast() throws IOException {
        SourceOperatorFactoryProvider provider = context -> AsyncExternalSourceOperatorFactory.builder(
            new NoopStorageProvider(),
            new NoopFormatReader(),
            StoragePath.of("s3://bucket/*.parquet"),
            context.attributes(),
            100,
            10,
            Runnable::run
        ).build();
        OperatorFactoryRegistry registry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run);
        LocalExecutionPlanner testPlanner = planner(registry, true, null);

        Attribute tsUnified = new FieldAttribute(
            Source.EMPTY,
            "ts",
            new EsField("ts", DataType.DATE_NANOS, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Attribute tsFileDatetime = new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATETIME);
        Attribute tsFileDateNanos = new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATE_NANOS);
        Attribute id = new FieldAttribute(
            Source.EMPTY,
            "id",
            new EsField("id", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Attribute rowPos = SyntheticColumns.newRowPositionMetadataAttribute(Source.EMPTY);

        // Mixed DATETIME + DATE_NANOS splits: ts undergoes a UNION_BY_NAME cast, so neither multi-key
        // TopNOperator nor single-key NumericTopNOperator may install a threshold side-channel.
        List<ExternalSplit> mixedSplits = List.of(
            FileSplit.withReadSchema(
                "file",
                StoragePath.of("s3://bucket/a.parquet"),
                0,
                100,
                ".parquet",
                Map.of(),
                Map.of(),
                null,
                ExternalSchema.fieldsOf(List.of(tsFileDatetime, id))
            ),
            FileSplit.withReadSchema(
                "file",
                StoragePath.of("s3://bucket/b.parquet"),
                0,
                100,
                ".parquet",
                Map.of(),
                Map.of(),
                null,
                ExternalSchema.fieldsOf(List.of(tsFileDateNanos, id))
            )
        );

        ExternalSourceExec mixedMultiSource = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/*.parquet",
            "file",
            List.of(tsUnified, id),
            Map.of(),
            Map.of(),
            null,
            10
        ).withSplits(mixedSplits);
        TopNExec mixedMultiTopN = new TopNExec(
            Source.EMPTY,
            mixedMultiSource,
            List.of(
                new Order(Source.EMPTY, tsUnified, Order.OrderDirection.DESC, Order.NullsPosition.LAST),
                new Order(Source.EMPTY, id, Order.OrderDirection.ASC, Order.NullsPosition.LAST)
            ),
            new Literal(Source.EMPTY, 5, DataType.INTEGER),
            64
        );
        TopNOperator.TopNOperatorFactory mixedMultiFactory = as(
            testPlanner.plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                mixedMultiTopN,
                EmptyIndexedByShardId.instance(),
                false
            ).driverFactories.get(0).driverSupplier().physicalOperation().intermediateOperatorFactories.get(0),
            TopNOperator.TopNOperatorFactory.class
        );
        assertThat(mixedMultiFactory.minCompetitive(), nullValue());

        ExternalSourceExec mixedSingleSource = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/*.parquet",
            "file",
            List.of(tsUnified, rowPos),
            Map.of(),
            Map.of(),
            null,
            10
        ).withSplits(mixedSplits);
        TopNExec mixedSingleTopN = new TopNExec(
            Source.EMPTY,
            mixedSingleSource,
            List.of(new Order(Source.EMPTY, tsUnified, Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(Source.EMPTY, 5, DataType.INTEGER),
            64
        );
        NumericTopNOperator.NumericTopNOperatorFactory mixedSingleFactory = as(
            testPlanner.plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                mixedSingleTopN,
                EmptyIndexedByShardId.instance(),
                false
            ).driverFactories.get(0).driverSupplier().physicalOperation().intermediateOperatorFactories.get(0),
            NumericTopNOperator.NumericTopNOperatorFactory.class
        );
        assertThat(mixedSingleFactory.thresholdSupplier(), nullValue());

        // Uniform DATE_NANOS splits: no reconciliation cast on ts, so both paths install their threshold.
        List<ExternalSplit> uniformSplits = List.of(
            FileSplit.withReadSchema(
                "file",
                StoragePath.of("s3://bucket/a.parquet"),
                0,
                100,
                ".parquet",
                Map.of(),
                Map.of(),
                null,
                ExternalSchema.fieldsOf(List.of(tsFileDateNanos, id))
            ),
            FileSplit.withReadSchema(
                "file",
                StoragePath.of("s3://bucket/b.parquet"),
                0,
                100,
                ".parquet",
                Map.of(),
                Map.of(),
                null,
                ExternalSchema.fieldsOf(List.of(tsFileDateNanos, id))
            )
        );
        TopNOperator.TopNOperatorFactory uniformMultiFactory = as(
            testPlanner.plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                new TopNExec(Source.EMPTY, mixedMultiSource.withSplits(uniformSplits), mixedMultiTopN.order(), mixedMultiTopN.limit(), 64),
                EmptyIndexedByShardId.instance(),
                false
            ).driverFactories.get(0).driverSupplier().physicalOperation().intermediateOperatorFactories.get(0),
            TopNOperator.TopNOperatorFactory.class
        );
        assertThat(uniformMultiFactory.minCompetitive(), notNullValue());

        NumericTopNOperator.NumericTopNOperatorFactory uniformSingleFactory = as(
            testPlanner.plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                new TopNExec(
                    Source.EMPTY,
                    mixedSingleSource.withSplits(uniformSplits),
                    mixedSingleTopN.order(),
                    mixedSingleTopN.limit(),
                    64
                ),
                EmptyIndexedByShardId.instance(),
                false
            ).driverFactories.get(0).driverSupplier().physicalOperation().intermediateOperatorFactories.get(0),
            NumericTopNOperator.NumericTopNOperatorFactory.class
        );
        assertThat(uniformSingleFactory.thresholdSupplier(), notNullValue());
    }

    public void testExternalTopNPreFilterInstallsMinCompetitiveAndOuterTopNDoesNotOverwrite() throws IOException {
        LocalExecutionPlanner testPlanner = externalTestPlanner();
        Attribute id = longField("id");
        Attribute grp = keywordField("grp");
        ExternalSourceExec externalSource = externalParquetSource(
            List.of(id, grp),
            List.of(fileSplit("s3://bucket/a.parquet", List.of(id, grp)))
        );

        // Collapsed single-split shape produced by ComputeService.collapseExternalSourceExchanges:
        // TopN -> Agg(FINAL) -> Agg(INITIAL) -> TopNPreFilter -> Filter -> ExternalSource
        FilterExec filter = new FilterExec(Source.EMPTY, externalSource, new IsNotNull(Source.EMPTY, grp));
        TopNPreFilterExec preFilter = preFilter(filter, id, false);
        var countAlias = new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        List<Attribute> groupings = List.of(id, grp);
        List<org.elasticsearch.xpack.esql.core.expression.NamedExpression> aggregates = List.of(countAlias, id, grp);
        List<Attribute> intermediateAttrs = AbstractPhysicalOperationProviders.intermediateAttributes(aggregates, groupings);
        AggregateExec initialAgg = new AggregateExec(
            Source.EMPTY,
            preFilter,
            groupings,
            aggregates,
            AggregatorMode.INITIAL,
            intermediateAttrs,
            64
        );
        AggregateExec finalAgg = new AggregateExec(
            Source.EMPTY,
            initialAgg,
            groupings,
            aggregates,
            AggregatorMode.FINAL,
            intermediateAttrs,
            64
        );
        TopNExec outerTopN = ascTopN(finalAgg, id, 10);

        List<Operator.OperatorFactory> collapsedOps = planSingleDriverOperators(testPlanner, outerTopN);
        assertThat(findOperatorFactory(collapsedOps, TopNPreFilterOperator.Factory.class).minCompetitive(), notNullValue());
        assertThat(findOperatorFactory(collapsedOps, TopNOperator.TopNOperatorFactory.class).minCompetitive(), nullValue());

        // Pass-through source column across EvalExec still installs SharedMinCompetitive.
        Alias extraEval = new Alias(
            Source.EMPTY,
            "next_id",
            new Add(Source.EMPTY, id, new Literal(Source.EMPTY, 1L, DataType.LONG), config())
        );
        EvalExec eval = new EvalExec(Source.EMPTY, externalSource, List.of(extraEval));
        assertThat(
            planSingleDriverOperator(testPlanner, preFilter(eval, id, false), TopNPreFilterOperator.Factory.class).minCompetitive(),
            notNullValue()
        );

        // Generic TopN pruning continues to walk through streaming row-preserving operators
        // such as MvExpandExec and compound EVAL nodes (UriPartsExec).
        MvExpandExec mvExpand = new MvExpandExec(Source.EMPTY, externalSource, grp, keywordField("grp_expanded"));
        assertThat(
            planSingleDriverOperator(testPlanner, ascTopN(mvExpand, id, 10), TopNOperator.TopNOperatorFactory.class).minCompetitive(),
            notNullValue()
        );
        UriPartsExec uriParts = new UriPartsExec(Source.EMPTY, externalSource, grp, List.of("scheme"), List.of(keywordField("url_scheme")));
        assertThat(
            planSingleDriverOperator(testPlanner, ascTopN(uriParts, id, 10), TopNOperator.TopNOperatorFactory.class).minCompetitive(),
            notNullValue()
        );
    }

    /**
     * Guardrail: CSV (non-DynamicThresholdAware) sources with a Hive partition leading sort key
     * must keep {@link SharedMinCompetitive} wired so format-agnostic partition pruning and
     * NULLS-FIRST early stop remain active. The dynamic kill switch disables only
     * {@code SharedGlobalTopK} merging.
     */
    public void testCsvHivePartitionKeepsMinCompetitiveAndKillSwitchGatesGlobalMerge() throws IOException {
        LocalExecutionPlanner testPlanner = externalTestPlanner();
        Attribute year = longField("year");
        Attribute ts = longField("ts");
        List<ExternalSplit> csvSplits = List.of(
            FileSplit.withReadSchema(
                "file",
                StoragePath.of("s3://bucket/year=2023/a.csv"),
                0,
                100,
                ".csv",
                Map.of(),
                Map.of("year", 2023L),
                null,
                ExternalSchema.fieldsOf(List.of(year, ts))
            ),
            FileSplit.withReadSchema(
                "file",
                StoragePath.of("s3://bucket/year=2025/b.csv"),
                0,
                100,
                ".csv",
                Map.of(),
                Map.of("year", 2025L),
                null,
                ExternalSchema.fieldsOf(List.of(year, ts))
            )
        );
        ExternalSourceExec csvSource = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/year=*/*.csv",
            "file",
            List.of(year, ts),
            Map.of(),
            Map.of(),
            null,
            10
        ).withSplits(csvSplits);
        TopNExec descYearTopN = new TopNExec(
            Source.EMPTY,
            csvSource,
            List.of(new Order(Source.EMPTY, year, Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(Source.EMPTY, 10, DataType.INTEGER),
            64
        );

        // Default (kill switch ON): both SharedMinCompetitive and SharedGlobalTopK are wired.
        TopNOperator.TopNOperatorFactory enabledFactory = findOperatorFactory(
            testPlanner.plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                descYearTopN,
                EmptyIndexedByShardId.instance(),
                false
            ).driverFactories.get(0).driverSupplier().physicalOperation().intermediateOperatorFactories,
            TopNOperator.TopNOperatorFactory.class
        );
        assertThat(enabledFactory.minCompetitive(), notNullValue());
        assertThat(enabledFactory.globalTopKMerge(), notNullValue());

        // Kill switch OFF: SharedMinCompetitive stays wired for Hive partition pruning, global merge is null.
        PlannerSettings disabledGlobalMerge = PlannerSettings.DEFAULTS.minCompetitiveGlobalMergeEnabled(false);
        TopNOperator.TopNOperatorFactory disabledFactory = findOperatorFactory(
            testPlanner.plan(
                "test",
                FoldContext.small(),
                disabledGlobalMerge,
                descYearTopN,
                EmptyIndexedByShardId.instance(),
                false
            ).driverFactories.get(0).driverSupplier().physicalOperation().intermediateOperatorFactories,
            TopNOperator.TopNOperatorFactory.class
        );
        assertThat(disabledFactory.minCompetitive(), notNullValue());
        assertThat(disabledFactory.globalTopKMerge(), nullValue());

        // Non-partition CSV data column also keeps SharedMinCompetitive wired; kill switch gates global merge.
        TopNExec descTsTopN = new TopNExec(
            Source.EMPTY,
            csvSource,
            List.of(new Order(Source.EMPTY, ts, Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(Source.EMPTY, 10, DataType.INTEGER),
            64
        );
        TopNOperator.TopNOperatorFactory dataEnabled = findOperatorFactory(
            testPlanner.plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                descTsTopN,
                EmptyIndexedByShardId.instance(),
                false
            ).driverFactories.get(0).driverSupplier().physicalOperation().intermediateOperatorFactories,
            TopNOperator.TopNOperatorFactory.class
        );
        assertThat(dataEnabled.minCompetitive(), notNullValue());
        assertThat(dataEnabled.globalTopKMerge(), notNullValue());
    }

    public void testExternalTopNPreFilterSkipsUnsupportedShapes() throws IOException {
        LocalExecutionPlanner testPlanner = externalTestPlanner();
        Attribute id = longField("id");
        Attribute grp = keywordField("grp");
        ExternalSourceExec externalSource = externalParquetSource(
            List.of(id, grp),
            List.of(fileSplit("s3://bucket/a.parquet", List.of(id, grp)))
        );

        // 1. Computed LONG key from EvalExec (not in externalSource.output()).
        Alias computedAlias = new Alias(
            Source.EMPTY,
            "computed_id",
            new Add(Source.EMPTY, id, new Literal(Source.EMPTY, 1L, DataType.LONG), config())
        );
        EvalExec eval = new EvalExec(Source.EMPTY, externalSource, List.of(computedAlias));
        assertThat(
            planSingleDriverOperator(testPlanner, preFilter(eval, computedAlias.toAttribute(), false), TopNPreFilterOperator.Factory.class)
                .minCompetitive(),
            nullValue()
        );

        // 2. UNION_BY_NAME reconciliation cast: mixed INTEGER + LONG splits for id.
        Attribute idInt = new ReferenceAttribute(Source.EMPTY, "id", DataType.INTEGER);
        Attribute idLong = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        List<ExternalSplit> mixedSplits = List.of(
            fileSplit("s3://bucket/a.parquet", List.of(idInt, grp)),
            fileSplit("s3://bucket/b.parquet", List.of(idLong, grp))
        );
        assertThat(
            planSingleDriverOperator(
                testPlanner,
                preFilter(externalSource.withSplits(mixedSplits), id, false),
                TopNPreFilterOperator.Factory.class
            ).minCompetitive(),
            nullValue()
        );

        // 3. nullsFirst == true.
        assertThat(
            planSingleDriverOperator(testPlanner, preFilter(externalSource, id, true), TopNPreFilterOperator.Factory.class)
                .minCompetitive(),
            nullValue()
        );

        // 4. Disallowed intervening operator: TopNPreFilterExec -> LimitExec -> ExternalSourceExec.
        LimitExec limit = new LimitExec(Source.EMPTY, externalSource, new Literal(Source.EMPTY, 100, DataType.INTEGER), null);
        assertThat(
            planSingleDriverOperator(testPlanner, preFilter(limit, id, false), TopNPreFilterOperator.Factory.class).minCompetitive(),
            nullValue()
        );

        // 5. Reverse-order competing threshold: AggregateExec -> TopNPreFilterExec -> TopNExec -> ExternalSourceExec.
        var countAlias = new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        AggregateExec reverseAgg = new AggregateExec(
            Source.EMPTY,
            preFilter(ascTopN(externalSource, id, 100), id, false),
            List.of(id, grp),
            List.of(countAlias, id, grp),
            AggregatorMode.SINGLE,
            List.of(),
            64
        );
        List<Operator.OperatorFactory> reverseOps = planSingleDriverOperators(testPlanner, reverseAgg);
        assertThat(findOperatorFactory(reverseOps, TopNPreFilterOperator.Factory.class).minCompetitive(), nullValue());
        assertThat(findOperatorFactory(reverseOps, TopNOperator.TopNOperatorFactory.class).minCompetitive(), notNullValue());

        // 6. pushedTopN != null.
        ExternalSourceExec withPushedTopN = externalSource.withPushedTopN(
            new BlockHash.TopNDef(List.of(new BlockHash.SortKey(0, true, false)), 7)
        );
        assertThat(
            planSingleDriverOperator(testPlanner, preFilter(withPushedTopN, id, false), TopNPreFilterOperator.Factory.class)
                .minCompetitive(),
            nullValue()
        );
    }

    public void testExternalTopNStopsAtLimitingAndStatefulUnaryNodes() throws IOException {
        LocalExecutionPlanner testPlanner = externalTestPlanner();
        Attribute id = longField("id");
        Attribute grp = keywordField("grp");
        ExternalSourceExec externalSource = externalParquetSource(
            List.of(id, grp),
            List.of(fileSplit("s3://bucket/a.parquet", List.of(id, grp)))
        );

        // Positive control on the same externalSource and id: pruning works through MvExpandExec.
        MvExpandExec mvExpand = new MvExpandExec(Source.EMPTY, externalSource, grp, keywordField("grp_expanded"));
        assertThat(
            planSingleDriverOperator(testPlanner, ascTopN(mvExpand, id, 10), TopNOperator.TopNOperatorFactory.class).minCompetitive(),
            notNullValue()
        );

        LimitExec limit = new LimitExec(Source.EMPTY, externalSource, new Literal(Source.EMPTY, 100, DataType.INTEGER), null);
        assertThat(
            planSingleDriverOperator(testPlanner, ascTopN(limit, id, 10), TopNOperator.TopNOperatorFactory.class).minCompetitive(),
            nullValue()
        );

        SampleExec sample = new SampleExec(Source.EMPTY, externalSource, new Literal(Source.EMPTY, 0.5d, DataType.DOUBLE));
        assertThat(
            planSingleDriverOperator(testPlanner, ascTopN(sample, id, 10), TopNOperator.TopNOperatorFactory.class).minCompetitive(),
            nullValue()
        );

        LimitByExec limitBy = new LimitByExec(
            Source.EMPTY,
            externalSource,
            new Literal(Source.EMPTY, 5, DataType.INTEGER),
            List.of(grp),
            64
        );
        assertThat(
            planSingleDriverOperator(testPlanner, ascTopN(limitBy, id, 10), TopNOperator.TopNOperatorFactory.class).minCompetitive(),
            nullValue()
        );

        TopNByExec topNBy = new TopNByExec(
            Source.EMPTY,
            externalSource,
            List.of(new Order(Source.EMPTY, grp, Order.OrderDirection.ASC, Order.NullsPosition.LAST)),
            new Literal(Source.EMPTY, 5, DataType.INTEGER),
            List.of(grp),
            64
        );
        assertThat(
            planSingleDriverOperator(testPlanner, ascTopN(topNBy, id, 10), TopNOperator.TopNOperatorFactory.class).minCompetitive(),
            nullValue()
        );

        FieldAttribute distinctKey = new FieldAttribute(
            Source.EMPTY,
            "distinct_key",
            new EsField("distinct_key", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        ExternalSourceExec distinctSource = externalParquetSource(
            List.of(id, grp, distinctKey),
            List.of(fileSplit("s3://bucket/distinct.parquet", List.of(id, grp, distinctKey)))
        );
        assertThat(
            planSingleDriverOperator(
                testPlanner,
                ascTopN(new MvExpandExec(Source.EMPTY, distinctSource, grp, keywordField("grp_expanded")), id, 10),
                TopNOperator.TopNOperatorFactory.class
            ).minCompetitive(),
            notNullValue()
        );
        DistinctByExec distinctBy = new DistinctByExec(Source.EMPTY, distinctSource, distinctKey, false);
        assertThat(
            planSingleDriverOperator(testPlanner, ascTopN(distinctBy, id, 10), TopNOperator.TopNOperatorFactory.class).minCompetitive(),
            nullValue()
        );

        FieldAttribute vec = new FieldAttribute(
            Source.EMPTY,
            "vec",
            new EsField("vec", DataType.DENSE_VECTOR, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        ExternalSourceExec vecSource = externalParquetSource(
            List.of(id, grp, vec),
            List.of(fileSplit("s3://bucket/vec.parquet", List.of(id, grp, vec)))
        );
        assertThat(
            planSingleDriverOperator(
                testPlanner,
                ascTopN(new MvExpandExec(Source.EMPTY, vecSource, grp, keywordField("grp_expanded")), id, 10),
                TopNOperator.TopNOperatorFactory.class
            ).minCompetitive(),
            notNullValue()
        );
        MMRExec mmr = new MMRExec(
            Source.EMPTY,
            vecSource,
            vec,
            new Literal(Source.EMPTY, 5, DataType.INTEGER),
            new Literal(Source.EMPTY, List.of(1.0f, 0.0f), DataType.DENSE_VECTOR),
            null
        );
        assertThat(
            planSingleDriverOperator(testPlanner, ascTopN(mmr, id, 10), TopNOperator.TopNOperatorFactory.class).minCompetitive(),
            nullValue()
        );

        // Exchange boundaries cannot be planned directly via planNode, so assert findExternalSourceBelow stops at them
        // while continuing across MvExpandExec on the same source.
        assertThat(LocalExecutionPlanner.findExternalSourceBelow(mvExpand), sameInstance(externalSource));
        assertThat(LocalExecutionPlanner.findExternalSourceBelow(new ExchangeExec(Source.EMPTY, externalSource)), nullValue());
        assertThat(
            LocalExecutionPlanner.findExternalSourceBelow(new ExchangeSinkExec(Source.EMPTY, List.of(id, grp), false, externalSource)),
            nullValue()
        );
    }

    public void testTopAggregationMultiKeyAndGating() throws IOException {
        LocalExecutionPlanner testPlanner = externalTestPlanner();
        Attribute id = longField("id");
        Attribute grp = keywordField("grp");
        Attribute vec = new FieldAttribute(
            Source.EMPTY,
            "vec",
            new EsField("vec", DataType.DENSE_VECTOR, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        ExternalSourceExec source = externalParquetSource(
            List.of(id, grp, vec),
            List.of(fileSplit("s3://bucket/a.parquet", List.of(id, grp, vec)))
        );

        Alias countAll = new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        AggregateExec singleAgg = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(grp),
            List.of(grp, countAll),
            AggregatorMode.SINGLE,
            List.of(grp, countAll.toAttribute()),
            64
        );
        Order descCount = new Order(Source.EMPTY, countAll.toAttribute(), Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        Order ascCount = new Order(Source.EMPTY, countAll.toAttribute(), Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        Order ascGrp = new Order(Source.EMPTY, grp, Order.OrderDirection.ASC, Order.NullsPosition.LAST);

        // Single-key COUNT(*) DESC LIMIT 10 -> attached with hasTieBreaker=false.
        HashAggregationOperator.TopAggregation singleKey = topAggregationOf(
            planSingleDriverOperator(
                testPlanner,
                new TopNExec(Source.EMPTY, singleAgg, List.of(descCount), new Literal(Source.EMPTY, 10, DataType.INTEGER), 64),
                HashAggregationOperator.Factory.class
            )
        );
        assertThat(singleKey, notNullValue());
        assertFalse(singleKey.hasTieBreaker());
        // Single-key COUNT(*) DESC LIMIT 100_000 (above 65_536) -> still attached (no regression).
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(Source.EMPTY, singleAgg, List.of(descCount), new Literal(Source.EMPTY, 100_000, DataType.INTEGER), 64),
                    HashAggregationOperator.Factory.class
                )
            ),
            notNullValue()
        );
        // Single-key COUNT(*) LIMIT 0 -> attached.
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(Source.EMPTY, singleAgg, List.of(descCount), new Literal(Source.EMPTY, 0, DataType.INTEGER), 64),
                    HashAggregationOperator.Factory.class
                )
            ),
            notNullValue()
        );
        // Multi-key SORT c DESC, grp ASC LIMIT 5 -> attached (Stage 1) with hasTieBreaker=true.
        HashAggregationOperator.TopAggregation multiKey = topAggregationOf(
            planSingleDriverOperator(
                testPlanner,
                new TopNExec(Source.EMPTY, singleAgg, List.of(descCount, ascGrp), new Literal(Source.EMPTY, 5, DataType.INTEGER), 64),
                HashAggregationOperator.Factory.class
            )
        );
        assertThat(multiKey, notNullValue());
        assertTrue(multiKey.hasTieBreaker());
        // Multi-key SORT c ASC, grp ASC LIMIT 5 -> attached (Stage 1 selectTopN supports ASC).
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(Source.EMPTY, singleAgg, List.of(ascCount, ascGrp), new Literal(Source.EMPTY, 5, DataType.INTEGER), 64),
                    HashAggregationOperator.Factory.class
                )
            ),
            notNullValue()
        );
        // Row-preserving ProjectExec and non-redefining EvalExec between AggregateExec and TopNExec -> attached.
        ProjectExec project = new ProjectExec(Source.EMPTY, singleAgg, List.of(grp, countAll.toAttribute()));
        EvalExec passthroughEval = new EvalExec(
            Source.EMPTY,
            project,
            List.of(
                new Alias(
                    Source.EMPTY,
                    "c2",
                    new Add(Source.EMPTY, countAll.toAttribute(), new Literal(Source.EMPTY, 1L, DataType.LONG), config())
                )
            )
        );
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(
                        Source.EMPTY,
                        passthroughEval,
                        List.of(descCount, ascGrp),
                        new Literal(Source.EMPTY, 5, DataType.INTEGER),
                        64
                    ),
                    HashAggregationOperator.Factory.class
                )
            ),
            notNullValue()
        );
        // EvalExec redefining c -> fresh AttributeId -> excluded.
        Alias redefinedC = new Alias(
            Source.EMPTY,
            "c",
            new Add(Source.EMPTY, countAll.toAttribute(), new Literal(Source.EMPTY, 1L, DataType.LONG), config())
        );
        EvalExec redefiningEval = new EvalExec(Source.EMPTY, singleAgg, List.of(redefinedC));
        Order descRedefinedC = new Order(Source.EMPTY, redefinedC.toAttribute(), Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(
                        Source.EMPTY,
                        redefiningEval,
                        List.of(descRedefinedC, ascGrp),
                        new Literal(Source.EMPTY, 5, DataType.INTEGER),
                        64
                    ),
                    HashAggregationOperator.Factory.class
                )
            ),
            nullValue()
        );
        // COUNT(field) -> attached.
        Alias countField = new Alias(Source.EMPTY, "cf", new Count(Source.EMPTY, id));
        AggregateExec countFieldAgg = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(grp),
            List.of(grp, countField),
            AggregatorMode.SINGLE,
            List.of(grp, countField.toAttribute()),
            64
        );
        Order descCountField = new Order(Source.EMPTY, countField.toAttribute(), Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(
                        Source.EMPTY,
                        countFieldAgg,
                        List.of(descCountField, ascGrp),
                        new Literal(Source.EMPTY, 5, DataType.INTEGER),
                        64
                    ),
                    HashAggregationOperator.Factory.class
                )
            ),
            notNullValue()
        );
        // Filtered COUNT(field) in SINGLE mode -> attached (delegates supportsTopAggregation).
        Alias filteredCount = new Alias(
            Source.EMPTY,
            "fc",
            new Count(
                Source.EMPTY,
                id,
                new GreaterThan(Source.EMPTY, id, new Literal(Source.EMPTY, 0L, DataType.LONG)),
                AggregateFunction.NO_WINDOW
            )
        );
        AggregateExec filteredCountAgg = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(grp),
            List.of(grp, filteredCount),
            AggregatorMode.SINGLE,
            List.of(grp, filteredCount.toAttribute()),
            64
        );
        Order descFilteredCount = new Order(Source.EMPTY, filteredCount.toAttribute(), Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(
                        Source.EMPTY,
                        filteredCountAgg,
                        List.of(descFilteredCount, ascGrp),
                        new Literal(Source.EMPTY, 5, DataType.INTEGER),
                        64
                    ),
                    HashAggregationOperator.Factory.class
                )
            ),
            notNullValue()
        );
        // Excluded: COUNT_DISTINCT (HLL++).
        Alias countDistinct = new Alias(
            Source.EMPTY,
            "cd",
            new CountDistinct(Source.EMPTY, id, Literal.TRUE, AggregateFunction.NO_WINDOW, null)
        );
        AggregateExec countDistinctAgg = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(grp),
            List.of(grp, countDistinct),
            AggregatorMode.SINGLE,
            List.of(grp, countDistinct.toAttribute()),
            64
        );
        Order descCountDistinct = new Order(Source.EMPTY, countDistinct.toAttribute(), Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(
                        Source.EMPTY,
                        countDistinctAgg,
                        List.of(descCountDistinct),
                        new Literal(Source.EMPTY, 10, DataType.INTEGER),
                        64
                    ),
                    HashAggregationOperator.Factory.class
                )
            ),
            nullValue()
        );
        // DenseVectorCountGroupingAggregatorFunction inherits exact count selectTopN, so both single-key and multi-key keep TopAggregation.
        Alias countVec = new Alias(Source.EMPTY, "cv", new Count(Source.EMPTY, vec));
        AggregateExec countVecAgg = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(grp),
            List.of(grp, countVec),
            AggregatorMode.SINGLE,
            List.of(grp, countVec.toAttribute()),
            64
        );
        Order descCountVec = new Order(Source.EMPTY, countVec.toAttribute(), Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        HashAggregationOperator.TopAggregation singleKeyDenseVecTop = topAggregationOf(
            planSingleDriverOperator(
                testPlanner,
                new TopNExec(Source.EMPTY, countVecAgg, List.of(descCountVec), new Literal(Source.EMPTY, 10, DataType.INTEGER), 64),
                HashAggregationOperator.Factory.class
            )
        );
        assertThat(singleKeyDenseVecTop, equalTo(new HashAggregationOperator.TopAggregation(0, false, 10, false)));
        HashAggregationOperator.TopAggregation multiKeyDenseVecTop = topAggregationOf(
            planSingleDriverOperator(
                testPlanner,
                new TopNExec(Source.EMPTY, countVecAgg, List.of(descCountVec, ascGrp), new Literal(Source.EMPTY, 10, DataType.INTEGER), 64),
                HashAggregationOperator.Factory.class
            )
        );
        assertThat(multiKeyDenseVecTop, equalTo(new HashAggregationOperator.TopAggregation(0, false, 10, true)));
        // Excluded: SUM (non-COUNT aggregator in Stage 1).
        Alias sumAlias = new Alias(Source.EMPTY, "s", new Sum(Source.EMPTY, id));
        AggregateExec sumAgg = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(grp),
            List.of(grp, sumAlias),
            AggregatorMode.SINGLE,
            List.of(grp, sumAlias.toAttribute()),
            64
        );
        Order descSum = new Order(Source.EMPTY, sumAlias.toAttribute(), Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(Source.EMPTY, sumAgg, List.of(descSum), new Literal(Source.EMPTY, 10, DataType.INTEGER), 64),
                    HashAggregationOperator.Factory.class
                )
            ),
            nullValue()
        );
        // Excluded: FilterExec (WHERE c > 1) between AggregateExec and TopNExec.
        FilterExec filter = new FilterExec(
            Source.EMPTY,
            singleAgg,
            new GreaterThan(Source.EMPTY, countAll.toAttribute(), new Literal(Source.EMPTY, 1L, DataType.LONG))
        );
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(Source.EMPTY, filter, List.of(descCount, ascGrp), new Literal(Source.EMPTY, 5, DataType.INTEGER), 64),
                    HashAggregationOperator.Factory.class
                )
            ),
            nullValue()
        );
        // Excluded: MvExpandExec between AggregateExec and TopNExec.
        Attribute grpExpanded = keywordField("grp_expanded");
        MvExpandExec mvExpand = new MvExpandExec(Source.EMPTY, singleAgg, grp, grpExpanded);
        Order ascGrpExpanded = new Order(Source.EMPTY, grpExpanded, Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(
                        Source.EMPTY,
                        mvExpand,
                        List.of(descCount, ascGrpExpanded),
                        new Literal(Source.EMPTY, 5, DataType.INTEGER),
                        64
                    ),
                    HashAggregationOperator.Factory.class
                )
            ),
            nullValue()
        );
        // Excluded: LimitExec between AggregateExec and TopNExec.
        LimitExec limit = new LimitExec(Source.EMPTY, singleAgg, new Literal(Source.EMPTY, 50, DataType.INTEGER), null);
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(Source.EMPTY, limit, List.of(descCount, ascGrp), new Literal(Source.EMPTY, 5, DataType.INTEGER), 64),
                    HashAggregationOperator.Factory.class
                )
            ),
            nullValue()
        );
        // Excluded: TopNByExec (LIMIT 5 BY grp).
        TopNByExec topNBy = new TopNByExec(
            Source.EMPTY,
            singleAgg,
            List.of(descCount),
            new Literal(Source.EMPTY, 5, DataType.INTEGER),
            List.of(grp),
            64
        );
        assertThat(topAggregationOf(planSingleDriverOperator(testPlanner, topNBy, HashAggregationOperator.Factory.class)), nullValue());
        // Excluded: primary sort is grouping key.
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(Source.EMPTY, singleAgg, List.of(ascGrp), new Literal(Source.EMPTY, 10, DataType.INTEGER), 64),
                    HashAggregationOperator.Factory.class
                )
            ),
            nullValue()
        );
        // Excluded: INITIAL partial mode.
        List<Attribute> initialIntermediate = AbstractPhysicalOperationProviders.intermediateAttributes(
            List.of(grp, countAll),
            List.of(grp)
        );
        AggregateExec initialAgg = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(grp),
            List.of(grp, countAll),
            AggregatorMode.INITIAL,
            initialIntermediate,
            64
        );
        Order descInitialCount = new Order(Source.EMPTY, initialIntermediate.get(1), Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        assertThat(
            topAggregationOf(
                planSingleDriverOperator(
                    testPlanner,
                    new TopNExec(Source.EMPTY, initialAgg, List.of(descInitialCount), new Literal(Source.EMPTY, 10, DataType.INTEGER), 64),
                    HashAggregationOperator.Factory.class
                )
            ),
            nullValue()
        );
    }

    public void testAggregationBlockHashRunCombineWiring() throws IOException {
        Attribute g1 = keywordField("g1");
        Attribute g2 = longField("g2");
        Alias countAll = new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        ExternalSourceExec source = externalParquetSource(List.of(g1, g2), List.of(fileSplit("s3://bucket/a.parquet", List.of(g1, g2))));
        AggregateExec agg = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(g1, g2),
            List.of(g1, g2, countAll),
            AggregatorMode.SINGLE,
            List.of(g1, g2, countAll.toAttribute()),
            64
        );
        String key = PlannerSettings.AGG_BLOCK_HASH_RUN_COMBINE_ENABLED.getKey();
        QueryPragmas unset = QueryPragmas.EMPTY;
        QueryPragmas pragmaFalse = new QueryPragmas(Settings.builder().put(key, false).build());
        QueryPragmas pragmaTrue = new QueryPragmas(Settings.builder().put(key, true).build());

        assertThat(runCombineFlagFor(agg, PlannerSettings.DEFAULTS.aggregationBlockHashRunCombineEnabled(true), unset), equalTo(true));
        assertThat(runCombineFlagFor(agg, PlannerSettings.DEFAULTS.aggregationBlockHashRunCombineEnabled(false), unset), equalTo(false));
        assertThat(
            runCombineFlagFor(agg, PlannerSettings.DEFAULTS.aggregationBlockHashRunCombineEnabled(true), pragmaFalse),
            equalTo(Build.current().isSnapshot() == false)
        );
        assertThat(
            runCombineFlagFor(agg, PlannerSettings.DEFAULTS.aggregationBlockHashRunCombineEnabled(false), pragmaTrue),
            equalTo(Build.current().isSnapshot())
        );

        Attribute val = new FieldAttribute(
            Source.EMPTY,
            "val",
            new EsField("val", DataType.DOUBLE, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Attribute step = longField("step");
        ExternalSourceExec tsSource = externalParquetSource(
            List.of(g1, g2, val, step),
            List.of(fileSplit("s3://bucket/b.parquet", List.of(g1, g2, val, step)))
        );
        TimeSeriesCollapseExec collapse = new TimeSeriesCollapseExec(Source.EMPTY, tsSource, val, step, List.of(g1, g2), 10L, 20L, 10L);
        assertThat(
            collapseRunCombineFlagFor(collapse, PlannerSettings.DEFAULTS.aggregationBlockHashRunCombineEnabled(true), unset),
            equalTo(true)
        );
        assertThat(
            collapseRunCombineFlagFor(collapse, PlannerSettings.DEFAULTS.aggregationBlockHashRunCombineEnabled(false), unset),
            equalTo(false)
        );
        assertThat(
            collapseRunCombineFlagFor(collapse, PlannerSettings.DEFAULTS.aggregationBlockHashRunCombineEnabled(true), pragmaFalse),
            equalTo(Build.current().isSnapshot() == false)
        );
        assertThat(
            collapseRunCombineFlagFor(collapse, PlannerSettings.DEFAULTS.aggregationBlockHashRunCombineEnabled(false), pragmaTrue),
            equalTo(Build.current().isSnapshot())
        );
    }

    private boolean runCombineFlagFor(AggregateExec agg, PlannerSettings plannerSettings, QueryPragmas queryPragmas) throws IOException {
        return findPlannedOperatorFactory(agg, plannerSettings, queryPragmas, HashAggregationOperator.Factory.class).runCombineEnabled();
    }

    private boolean collapseRunCombineFlagFor(TimeSeriesCollapseExec collapse, PlannerSettings plannerSettings, QueryPragmas queryPragmas)
        throws IOException {
        return findPlannedOperatorFactory(collapse, plannerSettings, queryPragmas, TimeSeriesCollapseOperator.Factory.class)
            .runCombineEnabled();
    }

    private <T extends Operator.OperatorFactory> T findPlannedOperatorFactory(
        PhysicalPlan planNode,
        PlannerSettings plannerSettings,
        QueryPragmas queryPragmas,
        Class<T> factoryClass
    ) throws IOException {
        SourceOperatorFactoryProvider provider = context -> AsyncExternalSourceOperatorFactory.builder(
            new NoopStorageProvider(),
            new NoopFormatReader(),
            StoragePath.of("s3://bucket/*.parquet"),
            context.attributes(),
            100,
            10,
            Runnable::run
        ).build();
        OperatorFactoryRegistry registry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run);
        LocalExecutionPlanner testPlanner = planner(registry, Settings.EMPTY, queryPragmas);
        LocalExecutionPlanner.LocalExecutionPlan plan = testPlanner.plan(
            "test",
            FoldContext.small(),
            plannerSettings,
            planNode,
            EmptyIndexedByShardId.instance(),
            false
        );
        return findOperatorFactory(
            plan.driverFactories.get(0).driverSupplier().physicalOperation().intermediateOperatorFactories,
            factoryClass
        );
    }

    public void testTopAggregationMultiKeyExecutionPrunesAndPreservesWinningTies() throws IOException {
        LocalExecutionPlanner testPlanner = externalTestPlanner();
        Attribute grp = keywordField("grp");
        ExternalSourceExec source = externalParquetSource(List.of(grp), List.of(fileSplit("s3://bucket/a.parquet", List.of(grp))));

        Alias countAll = new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        AggregateExec agg = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(grp),
            List.of(grp, countAll),
            AggregatorMode.SINGLE,
            List.of(grp, countAll.toAttribute()),
            64
        );
        Order descCount = new Order(Source.EMPTY, countAll.toAttribute(), Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        Order ascGrp = new Order(Source.EMPTY, grp, Order.OrderDirection.ASC, Order.NullsPosition.LAST);

        // Plan multi-key TopN and run only the HashAggregationOperator to observe rows_emitted.
        HashAggregationOperator.Factory prunedFactory = planSingleDriverOperator(
            testPlanner,
            new TopNExec(Source.EMPTY, agg, List.of(descCount, ascGrp), new Literal(Source.EMPTY, 5, DataType.INTEGER), 64),
            HashAggregationOperator.Factory.class
        );
        // Fixture: 3 groups with c=5, 5 tied at boundary c=3 (losing tie-breakers inserted FIRST so they have
        // LOWER groupIds than winning tie-breakers "t_a", "t_b"), and 12 low-count groups with c=1.
        List<String> keys = new ArrayList<>();
        addRepeated(keys, "z_high1", 5);
        addRepeated(keys, "z_high2", 5);
        addRepeated(keys, "z_high3", 5);
        addRepeated(keys, "t_m", 3);
        addRepeated(keys, "t_n", 3);
        addRepeated(keys, "t_o", 3);
        addRepeated(keys, "t_a", 3);
        addRepeated(keys, "t_b", 3);
        for (int i = 0; i < 12; i++) {
            keys.add("low_" + i);
        }
        Map<String, Long> prunedRows = runGroupCountOperator(prunedFactory, keys);
        assertEquals(8, prunedRows.size());
        assertEquals(Long.valueOf(3L), prunedRows.get("t_a"));
        assertEquals(Long.valueOf(3L), prunedRows.get("t_b"));
        assertEquals(Long.valueOf(3L), prunedRows.get("t_m"));
        assertEquals(Long.valueOf(3L), prunedRows.get("t_n"));
        assertEquals(Long.valueOf(3L), prunedRows.get("t_o"));
        assertEquals(Long.valueOf(5L), prunedRows.get("z_high1"));
        assertEquals(Long.valueOf(5L), prunedRows.get("z_high2"));
        assertEquals(Long.valueOf(5L), prunedRows.get("z_high3"));

        // Discriminating control: WHERE c > 1 between AggregateExec and TopNExec must NOT prune.
        FilterExec filter = new FilterExec(
            Source.EMPTY,
            agg,
            new GreaterThan(Source.EMPTY, countAll.toAttribute(), new Literal(Source.EMPTY, 1L, DataType.LONG))
        );
        HashAggregationOperator.Factory controlFactory = planSingleDriverOperator(
            testPlanner,
            new TopNExec(Source.EMPTY, filter, List.of(descCount, ascGrp), new Literal(Source.EMPTY, 5, DataType.INTEGER), 64),
            HashAggregationOperator.Factory.class
        );
        Map<String, Long> controlRows = runGroupCountOperator(controlFactory, keys);
        assertEquals(20, controlRows.size());
    }

    private static void addRepeated(List<String> out, String value, int times) {
        for (int i = 0; i < times; i++) {
            out.add(value);
        }
    }

    private static Map<String, Long> runGroupCountOperator(HashAggregationOperator.Factory factory, List<String> keys) {
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        DriverContext ctx = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
        Map<String, Long> out = new HashMap<>();
        try (var builder = blockFactory.newBytesRefBlockBuilder(keys.size())) {
            for (String k : keys) {
                builder.appendBytesRef(new BytesRef(k));
            }
            try (Page input = new Page(builder.build()); HashAggregationOperator op = factory.get(ctx)) {
                op.addInput(input);
                op.finish();
                while (op.isFinished() == false) {
                    try (Page page = op.getOutput()) {
                        if (page == null) {
                            break;
                        }
                        BytesRefBlock grpBlock = page.getBlock(0);
                        LongBlock cntBlock = page.getBlock(1);
                        BytesRef scratch = new BytesRef();
                        for (int i = 0; i < page.getPositionCount(); i++) {
                            grpBlock.getBytesRef(grpBlock.getFirstValueIndex(i), scratch);
                            out.put(scratch.utf8ToString(), cntBlock.getLong(i));
                        }
                    }
                }
            }
        }
        return out;
    }

    private static HashAggregationOperator.TopAggregation topAggregationOf(HashAggregationOperator.Factory factory) {
        return factory.topAggregation();
    }

    private LocalExecutionPlanner externalTestPlanner() throws IOException {
        SourceOperatorFactoryProvider provider = context -> AsyncExternalSourceOperatorFactory.builder(
            new NoopStorageProvider(),
            new NoopFormatReader(),
            StoragePath.of("s3://bucket/*.parquet"),
            context.attributes(),
            100,
            10,
            Runnable::run
        ).build();
        OperatorFactoryRegistry registry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run);
        return planner(registry, true, null);
    }

    /** {@link #externalTestPlanner()} whose source type counts as the file source, the only one that expands. */
    private LocalExecutionPlanner expandingExternalTestPlanner() throws IOException {
        SourceOperatorFactoryProvider provider = context -> AsyncExternalSourceOperatorFactory.builder(
            new NoopStorageProvider(),
            new NoopFormatReader(),
            StoragePath.of("s3://bucket/*.parquet"),
            context.attributes(),
            100,
            10,
            Runnable::run
        ).build();
        OperatorFactoryRegistry registry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run) {
            @Override
            public boolean isFileSourceFactory(String sourceType) {
                return true;
            }
        };
        return planner(registry, true, null);
    }

    private static FieldAttribute longField(String name) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    private static FieldAttribute keywordField(String name) {
        return new FieldAttribute(
            Source.EMPTY,
            name,
            new EsField(name, DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
    }

    private static FileSplit fileSplit(String uri, List<Attribute> readSchema) {
        return FileSplit.withReadSchema(
            "file",
            StoragePath.of(uri),
            0,
            100,
            ".parquet",
            Map.of(),
            Map.of(),
            null,
            ExternalSchema.fieldsOf(readSchema)
        );
    }

    private static ExternalSourceExec externalParquetSource(List<Attribute> output, List<ExternalSplit> splits) {
        return new ExternalSourceExec(Source.EMPTY, "s3://bucket/*.parquet", "file", output, Map.of(), Map.of(), null, 10).withSplits(
            splits
        );
    }

    private static TopNPreFilterExec preFilter(PhysicalPlan child, Attribute key, boolean nullsFirst) {
        return new TopNPreFilterExec(Source.EMPTY, child, key, new Literal(Source.EMPTY, 10, DataType.INTEGER), true, nullsFirst);
    }

    private static TopNExec ascTopN(PhysicalPlan child, Attribute sortKey, int limit) {
        return new TopNExec(
            Source.EMPTY,
            child,
            List.of(new Order(Source.EMPTY, sortKey, Order.OrderDirection.ASC, Order.NullsPosition.LAST)),
            new Literal(Source.EMPTY, limit, DataType.INTEGER),
            64
        );
    }

    private static List<Operator.OperatorFactory> planSingleDriverOperators(LocalExecutionPlanner testPlanner, PhysicalPlan plan) {
        return testPlanner.plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            plan,
            EmptyIndexedByShardId.instance(),
            false
        ).driverFactories.get(0).driverSupplier().physicalOperation().intermediateOperatorFactories;
    }

    private static <T extends Operator.OperatorFactory> T planSingleDriverOperator(
        LocalExecutionPlanner testPlanner,
        PhysicalPlan plan,
        Class<T> type
    ) {
        return findOperatorFactory(planSingleDriverOperators(testPlanner, plan), type);
    }

    private static <T extends Operator.OperatorFactory> T findOperatorFactory(List<Operator.OperatorFactory> factories, Class<T> type) {
        for (Operator.OperatorFactory factory : factories) {
            if (type.isInstance(factory)) {
                return type.cast(factory);
            }
        }
        throw new AssertionError("Expected operator factory of type [" + type.getSimpleName() + "] in " + factories);
    }

    private static final class NoopStorageProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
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

    private static final class NoopFormatReader implements NoConfigFormatReader {
        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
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
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public void close() {}
    }

    private EqlSourceOperator.Factory planEqlSource(String indices, EsqlExecutionInfo executionInfo, Settings nodeSettings)
        throws IOException {
        return planEqlSource(indices, List.of(), pragmas, executionInfo, nodeSettings);
    }

    private EqlSourceOperator.Factory planEqlSource(
        String indices,
        List<Attribute> output,
        QueryPragmas queryPragmas,
        EsqlExecutionInfo executionInfo,
        Settings nodeSettings
    ) throws IOException {
        EqlSourceExec eql = new EqlSourceExec(
            Source.EMPTY,
            "any where true",
            indices,
            Map.of(),
            EqlRelation.Mode.EVENT,
            output,
            null,
            null,
            null
        );
        LocalExecutionPlanner.LocalExecutionPlan plan = planner(
            null,
            true,
            null,
            null,
            FetchOperatorProvider.UNSUPPORTED,
            LocalExecutionPlanner.ExternalComputeContext.NONE,
            nodeSettings,
            config(queryPragmas),
            executionInfo
        ).plan("test", FoldContext.small(), PlannerSettings.DEFAULTS, eql, EmptyIndexedByShardId.instance(), randomBoolean());
        return (EqlSourceOperator.Factory) plan.driverFactories.get(0).driverSupplier().physicalOperation().sourceOperatorFactory;
    }

    private static EsqlExecutionInfo eqlExecutionInfo(String... remotes) {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.CCS_ONLY);
        executionInfo.initCluster("", EsqlExecutionInfo.LOCAL_CLUSTER_NAME_REPRESENTATION, "logs");
        for (String remote : remotes) {
            executionInfo.initCluster(remote, EsqlExecutionInfo.LOCAL_CLUSTER_NAME_REPRESENTATION, "logs");
        }
        return executionInfo;
    }

    private static void skipCluster(EsqlExecutionInfo executionInfo, String cluster) {
        executionInfo.swapCluster(
            cluster,
            (alias, info) -> new EsqlExecutionInfo.Cluster.Builder(info).setStatus(EsqlExecutionInfo.Cluster.Status.SKIPPED).build()
        );
    }

    private ExternalFieldExtractOperator.Factory planExtractFactory(
        LocalExecutionPlanner.ExternalComputeContext externalCompute,
        Executor producer,
        Executor fileRead
    ) throws IOException {
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(
            Map.of(),
            Map.of("file", context -> new DeferredNoopSourceFactory()),
            producer,
            fileRead
        );
        return planExtractFactory(operatorFactoryRegistry, externalCompute, null);
    }

    private ExternalFieldExtractOperator.Factory planExtractFactory(
        OperatorFactoryRegistry operatorFactoryRegistry,
        LocalExecutionPlanner.ExternalComputeContext externalCompute,
        @Nullable String datasetName
    ) throws IOException {
        Attribute id = new FieldAttribute(
            Source.EMPTY,
            "id",
            new EsField("id", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Attribute rowPos = SyntheticColumns.newRowPositionMetadataAttribute(Source.EMPTY);
        Attribute wide = new FieldAttribute(
            Source.EMPTY,
            "wide",
            new EsField("wide", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        ExternalSourceExec source = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/data.parquet",
            "file",
            List.of(id, rowPos),
            Map.of(),
            Map.of(),
            null,
            10
        ).withDeferredExtraction();
        if (datasetName != null) {
            source = source.withDatasetName(datasetName);
        }
        ExternalFieldExtractExec extract = new ExternalFieldExtractExec(Source.EMPTY, source, List.of(wide), rowPos);
        var plan = planner(operatorFactoryRegistry, true, null, externalCompute).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            extract,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        List<Operator.OperatorFactory> factories = plan.driverFactories.get(0)
            .driverSupplier()
            .physicalOperation().intermediateOperatorFactories;
        return (ExternalFieldExtractOperator.Factory) factories.stream()
            .filter(ExternalFieldExtractOperator.Factory.class::isInstance)
            .findFirst()
            .orElseThrow(() -> new AssertionError("no extract factory in " + factories));
    }

    private static DataSourceModule testFileDataSourceModule() {
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(new FormatSpec("parquet", Set.of(".parquet"), Set.of(), null));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", StorageProviderFactory.noConfigKeys(() -> new StorageProvider() {
                    @Override
                    public StorageChildren listChildren(StoragePath prefix, int limit) {
                        return null;
                    }

                    @Override
                    public StorageObject newObject(StoragePath path) {
                        return new AbstractTestStorageObject() {
                            @Override
                            public InputStream newStream() {
                                return InputStream.nullInputStream();
                            }

                            @Override
                            public InputStream newStream(long position, long length) {
                                return InputStream.nullInputStream();
                            }

                            @Override
                            public long length() {
                                return 100L;
                            }

                            @Override
                            public Instant lastModified() {
                                return Instant.EPOCH;
                            }

                            @Override
                            public boolean exists() {
                                return true;
                            }

                            @Override
                            public StoragePath path() {
                                return path;
                            }
                        };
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
                    public boolean exists(StoragePath path) {
                        return true;
                    }

                    @Override
                    public List<String> supportedSchemes() {
                        return List.of("s3");
                    }

                    @Override
                    public void close() {}
                }));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (ignoredSettings, blockFactory) -> new DeferredNoopFormatReader(blockFactory));
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        EncryptionService identityEncryption = new EncryptionService() {
            @Override
            public EncryptedData encrypt(byte[] bytes) {
                return new EncryptedData("test-key", bytes.clone());
            }

            @Override
            public byte[] decrypt(EncryptedData encryptedData) {
                return encryptedData.payload();
            }
        };
        return new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            TestBlockFactory.getNonBreakingInstance(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(identityEncryption),
            () -> false
        );
    }

    private static final class DeferredNoopFormatReader implements NoConfigFormatReader, ColumnExtractorAware {
        private final BlockFactory blockFactory;

        private DeferredNoopFormatReader(BlockFactory blockFactory) {
            this.blockFactory = blockFactory;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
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

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            return new CloseableIterator<>() {
                private boolean emitted;

                @Override
                public boolean hasNext() {
                    return emitted == false;
                }

                @Override
                public Page next() {
                    emitted = true;
                    long start = System.nanoTime();
                    while (System.nanoTime() - start < 50_000) {
                        Thread.onSpinWait();
                    }
                    return new Page(blockFactory.newConstantIntBlockWith(1, 1));
                }

                @Override
                public void close() {}
            };
        }
    }

    private static ExternalSourceExec parquetSourceWithSplit(@Nullable String datasetName) {
        List<Attribute> attrs = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/data.parquet",
            "file",
            attrs,
            Map.of(),
            Map.of(),
            null,
            10
        ).withSplits(List.of(new FileSplit("file", StoragePath.of("s3://bucket/data.parquet"), 0, 100, ".parquet", Map.of(), Map.of())));
        return datasetName == null ? exec : exec.withDatasetName(datasetName);
    }

    private static void runExternalSourcePlan(LocalExecutionPlanner planner, TestThreadPool threadPool, ExternalSourceExec source)
        throws Exception {
        OutputExec output = new OutputExec(source, Page::releaseBlocks);
        var plan = planner.plan("test", FoldContext.small(), PlannerSettings.DEFAULTS, output, EmptyIndexedByShardId.instance(), false);
        List<Driver> drivers = plan.createDrivers("test");
        for (Driver driver : drivers) {
            PlainActionFuture<Void> done = new PlainActionFuture<>();
            Driver.start(threadPool.getThreadContext(), EsExecutors.DIRECT_EXECUTOR_SERVICE, driver, Driver.DEFAULT_MAX_ITERATIONS, done);
            done.get(10, TimeUnit.SECONDS);
        }
    }

    private static final class DeferredNoopSourceFactory implements SourceOperator.SourceOperatorFactory, DeferredExtractionCapable {
        @Override
        public SourceOperator get(DriverContext driverContext) {
            return new SourceOperator() {
                @Override
                public Page getOutput() {
                    return null;
                }

                @Override
                public boolean isFinished() {
                    return true;
                }

                @Override
                public void finish() {}

                @Override
                public void close() {}
            };
        }

        @Override
        public String describe() {
            return "test-deferred-source";
        }

        @Override
        public SourceExtractors sourceExtractorsFor(DriverContext driverContext) {
            throw new AssertionError("planning must not open extractors");
        }
    }

    private static ExternalSourceExec simpleFileSource() {
        List<Attribute> attrs = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        return new ExternalSourceExec(Source.EMPTY, "s3://bucket/data.csv", "file", attrs, Map.of(), Map.of(), null, 10);
    }

    private static FixedExecutorBuilder attributingBuilder(String name) {
        return new FixedExecutorBuilder(
            Settings.EMPTY,
            name,
            1,
            1024,
            name,
            EsExecutors.TaskTrackingConfig.builder()
                .trackExecutionTime(EsExecutors.TaskTrackingConfig.DEFAULT_EXECUTION_TIME_EWMA_ALPHA_FOR_TEST)
                .attributeTaskLoad()
                .build()
        );
    }

    private static void runCharged(Executor charging, TaskExecutionTimeTrackingEsThreadPoolExecutor inner, long completed)
        throws Exception {
        charging.execute(() -> {
            long start = System.nanoTime();
            while (System.nanoTime() - start < 25_000) {
                Thread.onSpinWait();
            }
        });
        assertBusy(() -> assertThat(inner.getCompletedTaskCount(), equalTo(completed)));
    }

    private record PlannedExternalSource(SourceOperatorContext context, LocalExecutionPlanner.LocalExecutionPlan plan) {}

    private PlannedExternalSource planExternalSourceWithSplits(Settings extraNodeSettings, QueryPragmas queryPragmas, int splitCount)
        throws IOException {
        return planExternalSourceWithSplits(extraNodeSettings, queryPragmas, splitCount, FormatReader.NO_LIMIT, null);
    }

    /**
     * Plans an external source over {@code splitCount} statistics-free splits, with {@code pushedLimit} pushed into it
     * ({@link FormatReader#NO_LIMIT} for none) and, when non-null, an opaque {@code pushedFilter} pushed with it.
     */
    private PlannedExternalSource planExternalSourceWithSplits(
        Settings extraNodeSettings,
        QueryPragmas queryPragmas,
        int splitCount,
        int pushedLimit,
        @Nullable Object pushedFilter
    ) throws IOException {
        return planExternalSourceWithSplits(extraNodeSettings, queryPragmas, splitCount, pushedLimit, pushedFilter, null);
    }

    /**
     * Plans an external source over {@code splitCount} splits, with {@code pushedLimit} pushed into it
     * ({@link FormatReader#NO_LIMIT} for none) and, when non-null, an opaque {@code pushedFilter} pushed with it. Each split
     * carries {@code rowsPerSplit} row-count statistics, or none when it is null.
     */
    private PlannedExternalSource planExternalSourceWithSplits(
        Settings extraNodeSettings,
        QueryPragmas queryPragmas,
        int splitCount,
        int pushedLimit,
        @Nullable Object pushedFilter,
        @Nullable Long rowsPerSplit
    ) throws IOException {
        return planExternalSourceWithSplits(extraNodeSettings, queryPragmas, splitCount, pushedLimit, pushedFilter, rowsPerSplit, null);
    }

    private enum PlanWrap {
        NONE,
        REDUCING,
        WHERE_LIMIT
    }

    private static int maxDriverInstances(LocalExecutionPlanner.LocalExecutionPlan plan) {
        int max = 0;
        for (var factory : plan.driverFactories) {
            max = Math.max(max, factory.driverParallelism().instanceCount());
        }
        return max;
    }

    private PlannedExternalSource planExternalSourceWithSplits(
        Settings extraNodeSettings,
        QueryPragmas queryPragmas,
        int splitCount,
        int pushedLimit,
        @Nullable Object pushedFilter,
        @Nullable Long rowsPerSplit,
        @Nullable ListingContinuation listingContinuation
    ) throws IOException {
        return planExternalSourceWithSplits(
            extraNodeSettings,
            queryPragmas,
            splitCount,
            pushedLimit,
            pushedFilter,
            rowsPerSplit,
            listingContinuation,
            PlanWrap.NONE
        );
    }

    private PlannedExternalSource planExternalSourceWithSplits(
        Settings extraNodeSettings,
        QueryPragmas queryPragmas,
        int splitCount,
        int pushedLimit,
        @Nullable Object pushedFilter,
        @Nullable Long rowsPerSplit,
        @Nullable ListingContinuation listingContinuation,
        PlanWrap wrap
    ) throws IOException {
        AtomicReference<SourceOperatorContext> captured = new AtomicReference<>();
        SourceOperatorFactoryProvider provider = capturingProvider(captured);
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(Map.of(), Map.of("file", provider), Runnable::run);
        List<Attribute> attrs = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        List<ExternalSplit> splits = new ArrayList<>(splitCount);
        for (int i = 0; i < splitCount; i++) {
            StoragePath path = StoragePath.of("s3://test-bucket/data/part-" + i + ".csv");
            splits.add(
                rowsPerSplit == null
                    ? new FileSplit("file", path, 0, 10, ".csv", Map.of(), Map.of())
                    : FileSplit.withSplitStats(
                        "file",
                        path,
                        0,
                        10,
                        ".csv",
                        Map.of(),
                        Map.of(),
                        null,
                        new SplitStats.Builder().rowCount(rowsPerSplit).build()
                    )
            );
        }
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            "s3://test-bucket/data/*.csv",
            "file",
            attrs,
            Map.of(),
            Map.of(),
            null,
            10
        ).withSplits(splits);
        if (pushedLimit != FormatReader.NO_LIMIT) {
            exec = exec.withPushedLimit(pushedLimit);
        }
        if (pushedFilter != null) {
            exec = exec.withPushedFilter(pushedFilter);
        }
        if (listingContinuation != null) {
            exec = exec.withListingContinuation(listingContinuation);
        }
        PhysicalPlan tree = switch (wrap) {
            case NONE -> exec;
            case REDUCING -> new AggregateExec(
                Source.EMPTY,
                exec,
                List.of(),
                List.of(new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")))),
                AggregatorMode.SINGLE,
                List.of(),
                10
            );
            case WHERE_LIMIT -> new LimitExec(
                Source.EMPTY,
                new FilterExec(Source.EMPTY, exec, new IsNotNull(Source.EMPTY, exec.output().getFirst())),
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                null
            );
        };
        LocalExecutionPlanner.LocalExecutionPlan plan = planner(operatorFactoryRegistry, extraNodeSettings, queryPragmas).plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            tree,
            EmptyIndexedByShardId.instance(),
            randomBoolean()
        );
        assertThat(captured.get(), notNullValue());
        return new PlannedExternalSource(captured.get(), plan);
    }

    private static ListingContinuation listingContinuation() {
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "csv", "s3://test-bucket/data/*.csv"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        return new ListingContinuation(seed, new ListingResume("tok-1", 0, 0));
    }

    private Configuration config() {
        return config(pragmas);
    }

    private Configuration config(QueryPragmas queryPragmas) {
        return new Configuration(
            randomInstantBetween(Instant.EPOCH, Instant.ofEpochMilli(Long.MAX_VALUE)),
            randomLocale(random()),
            "test_user",
            "test_cluster",
            queryPragmas,
            AnalyzerSettings.QUERY_RESULT_TRUNCATION_MAX_SIZE.getDefault(null),
            AnalyzerSettings.QUERY_RESULT_TRUNCATION_DEFAULT_SIZE.getDefault(null),
            StringUtils.EMPTY,
            false,
            Map.of(),
            System.nanoTime(),
            randomBoolean(),
            AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_MAX_SIZE.getDefault(null),
            AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_DEFAULT_SIZE.getDefault(null),
            ResolvedSettings.EMPTY.withOverride(QuerySettings.TIME_ZONE, randomZone().normalized()),
            Map.of()
        );
    }

    private EsPhysicalOperationProviders esPhysicalOperationProviders(List<EsPhysicalOperationProviders.ShardContext> shardContexts) {
        return new EsPhysicalOperationProviders(
            FoldContext.small(),
            TEST_CFG,
            new IndexedByShardIdFromList<>(shardContexts),
            null,
            PlannerSettings.DEFAULTS,
            () -> 0L,
            QueryWarnings.EMIT
        );
    }

    /** Whether the mapping of the shards is one under which documents keep the fields it does not declare. */
    private boolean mappingKeepsUnmappedFields = false;

    private List<EsPhysicalOperationProviders.ShardContext> createShardContexts() throws IOException {
        int numShards = randomIntBetween(1, 1000);
        List<EsPhysicalOperationProviders.ShardContext> shardContexts = new ArrayList<>(numShards);
        var searcher = new ContextIndexSearcher(
            reader(),
            IndexSearcher.getDefaultSimilarity(),
            IndexSearcher.getDefaultQueryCache(),
            TrivialQueryCachingPolicy.NEVER,
            true
        );
        for (int i = 0; i < numShards; i++) {
            SearchExecutionContext searchExecutionContext = createSearchExecutionContext(createMapperService(topMapping(b -> {
                if (mappingKeepsUnmappedFields) {
                    b.field("dynamic", false);
                }
                b.startObject("properties").startObject("point").field("type", "geo_point").endObject().endObject();
            })), searcher);
            // As the compute service does, the shard resolves the field the plan reads that some shards may not map
            EsqlSearchExecutionContext esqlContext = new EsqlSearchExecutionContext(
                searchExecutionContext,
                QueryWarnings.EMIT,
                Set.of("potentially_unmapped")
            );
            shardContexts.add(
                new EsPhysicalOperationProviders.DefaultShardContext(i, new NoOpReleasable(), esqlContext, AliasFilter.EMPTY)
            );
        }
        releasables.add(searcher);
        return shardContexts;
    }

    private IndexReader reader() {
        if (reader != null) {
            return reader;
        }
        try (
            RandomIndexWriter writer = new RandomIndexWriter(
                random(),
                directory,
                newIndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE)
            )
        ) {
            for (int d = 0; d < 10; d++) {
                List<IndexableField> doc = new ArrayList<>();
                doc.add(new SortedNumericDocValuesField("s", d));
                writer.addDocument(doc);
            }
            reader = writer.getReader();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        return reader;
    }

    public void testPagedStatsFoldRequiresExchangeSink() throws IOException {
        OperatorFactoryRegistry operatorFactoryRegistry = new OperatorFactoryRegistry(
            Map.of(),
            Map.of("file", context -> new DeferredNoopSourceFactory()),
            Runnable::run,
            Runnable::run
        );
        FieldAttribute valAttr = new FieldAttribute(
            Source.EMPTY,
            "v",
            new EsField("v", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", "file:///test/*.parquet"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        ListingContinuation cont = new ListingContinuation(seed, new ListingResume("tok-1", 0, 0));
        PagedStatsFoldSpec spec = new PagedStatsFoldSpec(
            List.of(new org.elasticsearch.xpack.esql.expression.function.aggregate.Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*"))),
            List.of(DataType.LONG),
            true,
            Set.of(),
            AttributeSet.of(valAttr)
        );
        ExternalSourceExec source = new ExternalSourceExec(
            Source.EMPTY,
            "file:///test/*.parquet",
            "file",
            List.of(valAttr),
            Map.of(),
            Map.of(),
            null,
            10
        ).withListingContinuation(cont.withPagedStatsFoldSpec(spec));

        IllegalStateException err = expectThrows(
            IllegalStateException.class,
            () -> planner(operatorFactoryRegistry, true).plan(
                "test",
                FoldContext.small(),
                PlannerSettings.DEFAULTS,
                source,
                EmptyIndexedByShardId.instance(),
                false
            )
        );
        assertEquals("hybrid MATCH stats page requires an exchange sink", err.getMessage());
    }

    public void testAsyncMatchSourceOperatorClosesConsumerEvenWhenQueueCloseThrows() throws Exception {
        FieldAttribute valAttr = new FieldAttribute(
            Source.EMPTY,
            "v",
            new EsField("v", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", "file:///test/*.parquet"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        PagedStatsFoldSpec spec = new PagedStatsFoldSpec(
            List.of(new Count(Source.EMPTY, valAttr)),
            List.of(DataType.LONG),
            true,
            Set.of(),
            AttributeSet.of(valAttr)
        );
        ListingContinuation cont = new ListingContinuation(seed, new ListingResume("tok-1", 1, 1)).withPagedStatsFoldSpec(spec);
        Releasable throwingLease = () -> { throw new RuntimeException("boom lease"); };
        SplitStats.Builder statsBuilder = new SplitStats.Builder().rowCount(10);
        int col = statsBuilder.addColumn("v");
        statsBuilder.nullCount(col, 0);
        statsBuilder.min(col, 1L);
        statsBuilder.max(col, 10L);
        FileSplit servable = FileSplit.withSplitStats(
            "test",
            StoragePath.of("file:///test/a.parquet"),
            0,
            1024,
            "parquet",
            Map.of(),
            Map.of(),
            null,
            statsBuilder.build()
        );
        FileSplit unservable = new FileSplit("test", StoragePath.of("file:///test/b.parquet"), 0, 1024, "parquet", Map.of(), Map.of());
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(servable), cont, 1, 1);
        queue.setRefill(
            (c, cancelled, listener) -> listener.onResponse(
                new SplitDiscoveryResult(List.of(unservable), 1, false, 0L, null, null, List.of()).withPlanningReservation(throwingLease)
            )
        );
        assertTrue(queue.refill(() -> false).isDone());
        assertTrue(queue.isStatsFoldDone());

        LocalExecutionPlanner.AsyncMatchSourceOperator op = new LocalExecutionPlanner.AsyncMatchSourceOperator(queue);
        RuntimeException err = expectThrows(RuntimeException.class, op::close);
        assertEquals("boom lease", err.getMessage());
        assertNull("closeStatsFoldConsumer() in finally must still release untaken MATCH page", queue.takeStatsFoldPage());
    }

    public void testDuplicateAggregateFunctionsPreserveIntermediateLayout() throws IOException {
        Attribute grp = longField("g");
        Attribute val = longField("v");
        var blockFactory = TestBlockFactory.getNonBreakingInstance();
        Page input = new Page(
            blockFactory.newLongArrayVector(new long[] { 1L, 1L, 2L }, 3).asBlock(),
            blockFactory.newLongArrayVector(new long[] { 10L, 20L, 5L }, 3).asBlock()
        );
        LocalSourceExec source = new LocalSourceExec(Source.EMPTY, List.of(grp, val), LocalSupplier.of(input));
        List<NamedExpression> aggs = List.of(
            grp,
            new Alias(Source.EMPTY, "c1", new Count(Source.EMPTY, val)),
            new Alias(Source.EMPTY, "c2", new Count(Source.EMPTY, val)),
            new Alias(Source.EMPTY, "s", new Sum(Source.EMPTY, val))
        );
        List<Attribute> intermediateAttrs = AbstractPhysicalOperationProviders.intermediateAttributes(aggs, List.of(grp));
        assertThat("each aggregate gets its own intermediate state", intermediateAttrs, hasSize(1 + 2 * 2 + 2));

        AggregateExec initialAgg = new AggregateExec(
            Source.EMPTY,
            source,
            List.of(grp),
            aggs,
            AggregatorMode.INITIAL,
            intermediateAttrs,
            64
        );
        AggregateExec finalAgg = new AggregateExec(
            Source.EMPTY,
            initialAgg,
            List.of(grp),
            aggs,
            AggregatorMode.FINAL,
            intermediateAttrs,
            64
        );

        var op = planner().plan(
            "test",
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            finalAgg,
            EmptyIndexedByShardId.instance(),
            false
        ).driverFactories.get(0).driverSupplier().physicalOperation();
        List<Page> pages = runPlanned(op);
        try {
            assertThat(longRows(pages), containsInAnyOrder(List.of(1L, 2L, 2L, 30L), List.of(2L, 1L, 1L, 5L)));
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }
}
