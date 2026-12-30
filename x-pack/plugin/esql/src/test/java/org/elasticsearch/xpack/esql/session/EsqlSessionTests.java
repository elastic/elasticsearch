/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesFailure;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.DatasetMapping;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactoryProvider;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.PlanProfile;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.compute.spill.QueryScopeRegistry;
import org.elasticsearch.compute.test.FakeCpuClock;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.iplocation.api.IpLocationService;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.useragent.api.UserAgentParserRegistry;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.analysis.InSubqueryResolver;
import org.elasticsearch.xpack.esql.analysis.PreAnalyzer;
import org.elasticsearch.xpack.esql.approximation.ApproximationPlan;
import org.elasticsearch.xpack.esql.approximation.ApproximationSettings;
import org.elasticsearch.xpack.esql.approximation.ApproximationVerifier;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.datasources.DatasetClosedException;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSpec;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor;
import org.elasticsearch.xpack.esql.datasources.PartitionSpec;
import org.elasticsearch.xpack.esql.datasources.SchemaReconciliation;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.SchemaCacheEntry;
import org.elasticsearch.xpack.esql.datasources.cache.SchemaCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.StatisticsKey;
import org.elasticsearch.xpack.esql.datasources.cache.TestDatasetIdentities;
import org.elasticsearch.xpack.esql.datasources.glob.FolderRangePredicate;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.dsltranslate.ViewRequestFilterRewriter;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionRegistry;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.GrantedNames;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.index.MappingException;
import org.elasticsearch.xpack.esql.inference.InferenceService;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.QuerySetting;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.join.SemiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanHolder;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.plugin.TransportActionServices;
import org.elasticsearch.xpack.esql.telemetry.Metrics;
import org.elasticsearch.xpack.esql.telemetry.PlanTelemetry;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.stream.Collectors.toMap;
import static java.util.stream.Collectors.toSet;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.rewriteDatasetsUnsecured;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

public class EsqlSessionTests extends ESTestCase {

    private static final ProjectMetadata PROJECT = ProjectMetadata.builder(ProjectId.DEFAULT)
        .putCustom(
            DatasetMetadata.TYPE,
            new DatasetMetadata(
                Map.of(
                    "sales",
                    new Dataset("sales", new DataSourceReference("s3_main"), "*", null, Map.of()),
                    "returns",
                    new Dataset("returns", new DataSourceReference("s3_main"), "*", null, Map.of()),
                    "clicks",
                    new Dataset("clicks", new DataSourceReference("gcs_web"), "*", null, Map.of())
                )
            )
        )
        .build();

    public void testUnknownFirstFileWinsRenamePreservesNativeCacheStats() throws Exception {
        assertPinnedRenamePreservesNativeCacheStats(false, false);
    }

    public void testKnownFirstFileWinsRenamePreservesNativeCacheStats() throws Exception {
        assertPinnedRenamePreservesNativeCacheStats(true, false);
    }

    public void testUnknownFirstFileWinsRenameWithRowDropsPreservesNativeCacheStats() throws Exception {
        assertPinnedRenamePreservesNativeCacheStats(false, true);
    }

    public void testKnownFirstFileWinsRenameWithRowDropsPreservesNativeCacheStats() throws Exception {
        assertPinnedRenamePreservesNativeCacheStats(true, true);
    }

    private void assertPinnedRenamePreservesNativeCacheStats(boolean knownNativeTypes, boolean dropRowCount) throws Exception {
        String anchor = "s3://bucket/a.parquet";
        String drift = "s3://bucket/b.parquet";
        String resource = anchor + "," + drift;
        List<Attribute> schema = List.of(
            new ReferenceAttribute(EMPTY, "y", DataType.INTEGER),
            new ReferenceAttribute(EMPTY, "z", DataType.INTEGER)
        );
        ExternalSchema readSchema = new ExternalSchema(ExternalSchema.fieldsOf(schema));
        Map<String, Object> config = Map.of("schema_resolution", "first_file_wins");
        AtomicInteger sourcePathReads = new AtomicInteger();
        ExternalRelation relation = new ExternalRelation(
            EMPTY,
            resource,
            new SimpleSourceMetadata(ExternalSchema.fieldsOf(schema), "parquet", resource, null, null, Map.of(), config),
            schema,
            GlobExpander.fileListOf(
                List.of(
                    new StorageEntry(StoragePath.of(anchor), 100, Instant.EPOCH),
                    new StorageEntry(StoragePath.of(drift), 100, Instant.EPOCH)
                ),
                resource
            ),
            Map.of(
                StoragePath.of(anchor),
                new SchemaReconciliation.FileSchemaInfo(readSchema, null, null, Map.of("x", DataType.INTEGER, "z", DataType.INTEGER)),
                StoragePath.of(drift),
                new SchemaReconciliation.FileSchemaInfo(
                    readSchema,
                    null,
                    null,
                    knownNativeTypes ? Map.of("x", DataType.LONG, "z", DataType.INTEGER) : null
                )
            ),
            null,
            List.of(),
            DeclaredReadSpec.of(Map.of("y", "x"), Map.of(), Set.of("y"))
        ) {
            @Override
            public String sourcePath() {
                sourcePathReads.incrementAndGet();
                return super.sourcePath();
            }
        };
        Map<String, EsqlSession.PinnedColumns> pinnedReads = new HashMap<>();
        EsqlSession.collectPinnedReads(relation, dropRowCount, pinnedReads);
        assertEquals("classify the resource once, not once per file", 1, sourcePathReads.get());
        assertEquals(
            Map.of(drift, new EsqlSession.PinnedColumns(knownNativeTypes ? Set.of("x") : Set.of("x", "z"), dropRowCount)),
            pinnedReads
        );

        Map<String, Object> contribution = Map.of(
            ExternalStats.MTIME_MILLIS_KEY,
            0L,
            SourceStatisticsSerializer.STATS_ROW_COUNT,
            2L,
            SourceStatisticsSerializer.columnValueCountKey("x"),
            0L,
            SourceStatisticsSerializer.columnNullCountKey("x"),
            2L,
            SourceStatisticsSerializer.columnValueCountKey("z"),
            2L,
            SourceStatisticsSerializer.columnNullCountKey("z"),
            0L,
            SourceStatisticsSerializer.columnMinKey("z"),
            1,
            SourceStatisticsSerializer.columnMaxKey("z"),
            2
        );
        Map<String, List<Map<String, Object>>> captured = Map.of(anchor, List.of(contribution), drift, List.of(contribution));
        Map<String, List<Map<String, Object>>> stripped = EsqlSession.stripPinnedContributions(captured, pinnedReads);
        assertSame(captured.get(anchor), stripped.get(anchor));
        assertEquals(0L, contribution.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        Map<String, Object> strippedDrift = stripped.get(drift).getFirst();
        assertFalse(strippedDrift.containsKey(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertFalse(strippedDrift.containsKey(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertEquals(0L, strippedDrift.get(ExternalStats.MTIME_MILLIS_KEY));
        assertEquals(dropRowCount == false, strippedDrift.containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals(
            knownNativeTypes && dropRowCount == false,
            strippedDrift.containsKey(SourceStatisticsSerializer.columnValueCountKey("z"))
        );

        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            SchemaCacheKey key = SchemaCacheKey.build(drift, 0L, TestDatasetIdentities.identity("parquet", "", config), false);
            Map<String, Object> nativeStats = Map.of(
                SourceStatisticsSerializer.columnValueCountKey("x"),
                2L,
                SourceStatisticsSerializer.columnNullCountKey("x"),
                0L,
                SourceStatisticsSerializer.columnMinKey("x"),
                3_000_000_000L,
                SourceStatisticsSerializer.columnMaxKey("x"),
                4_000_000_000L
            );
            cache.putSchema(
                key,
                SchemaCacheEntry.from(
                    List.of(datasetColumn("x", DataType.LONG, false), datasetColumn("z", DataType.INTEGER, false)),
                    "parquet",
                    drift,
                    nativeStats,
                    config
                )
            );
            cache.reconcileSourceStatsFromContributions(stripped);

            SchemaCacheEntry cached = cache.getSchemaIfPresent(key);
            assertNotNull(cached);
            assertNotNull(cached);
            Map<String, Object> metadata = servedMetadata(cache, key, cached);
            nativeStats.forEach((stat, value) -> assertEquals(stat, value, metadata.get(stat)));
            assertEquals(dropRowCount ? null : 2L, metadata.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(
                knownNativeTypes && dropRowCount == false ? 2L : null,
                metadata.get(SourceStatisticsSerializer.columnValueCountKey("z"))
            );
        }
    }

    public void testPinnedColumnsMergedWithUnionsColumnsAndDropRowCount() {
        EsqlSession.PinnedColumns merged = new EsqlSession.PinnedColumns(Set.of("x"), false).mergedWith(
            new EsqlSession.PinnedColumns(Set.of("z"), true)
        );
        assertEquals(Set.of("x", "z"), merged.columns());
        assertTrue(merged.dropRowCount());
    }

    public void testEmptyPinnedReadsLeavesCapturedContributionsUnchanged() {
        Map<String, List<Map<String, Object>>> captured = Map.of("s3://bucket/a.parquet", List.of(pinnedValContribution()));
        assertSame(captured, EsqlSession.stripPinnedContributions(captured, Map.of()));
    }

    public void testPinnedHarvestsStrippedAfterExecution() throws Exception {
        // Reconcile must strip after collect: empty pins would pass the harvest through and
        // overwrite native cache stats. Matches the post-run collect-then-reconcile order.
        String path = "s3://bucket/a.parquet";
        Map<String, Object> config = Map.of("schema_resolution", "union_by_name");
        Map<String, Object> contribution = pinnedValContribution();
        Map<String, List<Map<String, Object>>> captured = Map.of(path, List.of(contribution));

        Map<String, EsqlSession.PinnedColumns> pinnedReads = new HashMap<>();
        assertSame(
            "reconcile before collect would commit the pinned harvest into the cache",
            captured,
            EsqlSession.stripPinnedContributions(captured, pinnedReads)
        );

        EsqlSession.collectPinnedReads(unionByNamePinnedRelation(path), false, pinnedReads);
        assertEquals(Map.of(path, new EsqlSession.PinnedColumns(Set.of("val"), false)), pinnedReads);

        Map<String, List<Map<String, Object>>> stripped = EsqlSession.stripPinnedContributions(captured, pinnedReads);
        Map<String, Object> strippedContribution = stripped.get(path).getFirst();
        assertFalse(strippedContribution.containsKey(SourceStatisticsSerializer.columnValueCountKey("val")));
        assertFalse(strippedContribution.containsKey(SourceStatisticsSerializer.columnNullCountKey("val")));
        assertFalse(strippedContribution.containsKey(SourceStatisticsSerializer.columnMinKey("val")));
        assertFalse(strippedContribution.containsKey(SourceStatisticsSerializer.columnMaxKey("val")));
        assertEquals(2L, strippedContribution.get(SourceStatisticsSerializer.STATS_ROW_COUNT));

        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            SchemaCacheKey key = SchemaCacheKey.build(path, 0L, TestDatasetIdentities.identity("parquet", "", config), false);
            Map<String, Object> nativeStats = Map.of(
                SourceStatisticsSerializer.columnValueCountKey("val"),
                2L,
                SourceStatisticsSerializer.columnNullCountKey("val"),
                0L,
                SourceStatisticsSerializer.columnMinKey("val"),
                3L,
                SourceStatisticsSerializer.columnMaxKey("val"),
                4L
            );
            cache.putSchema(
                key,
                SchemaCacheEntry.from(List.of(datasetColumn("val", DataType.LONG, false)), "parquet", path, nativeStats, config)
            );
            cache.reconcileSourceStatsFromContributions(stripped);

            SchemaCacheEntry cached = cache.getSchemaIfPresent(key);
            assertNotNull(cached);
            assertNotNull(cached);
            Map<String, Object> metadata = servedMetadata(cache, key, cached);
            nativeStats.forEach((stat, value) -> assertEquals(stat, value, metadata.get(stat)));
            // Unpinned row_count from a dropRowCount=false pin must land, proving overlay ran.
            assertEquals(2L, metadata.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    public void testPinnedReadsFromSeparatePlansMergeBeforeReconcile() {
        // IN / inline-join: each executed plan collects into the same map after that run,
        // then one strip sees every pinned file.
        String subplanPath = "s3://bucket/sub.parquet";
        String mainPath = "s3://bucket/main.parquet";
        Map<String, EsqlSession.PinnedColumns> pinnedReads = new HashMap<>();
        EsqlSession.collectPinnedReads(unionByNamePinnedRelation(subplanPath), false, pinnedReads);
        EsqlSession.collectPinnedReads(unionByNamePinnedRelation(mainPath), true, pinnedReads);
        assertEquals(
            Map.of(
                subplanPath,
                new EsqlSession.PinnedColumns(Set.of("val"), false),
                mainPath,
                new EsqlSession.PinnedColumns(Set.of("val"), true)
            ),
            pinnedReads
        );

        Map<String, Object> contribution = pinnedValContribution();
        Map<String, List<Map<String, Object>>> captured = Map.of(subplanPath, List.of(contribution), mainPath, List.of(contribution));
        Map<String, List<Map<String, Object>>> stripped = EsqlSession.stripPinnedContributions(captured, pinnedReads);
        Map<String, Object> strippedSub = stripped.get(subplanPath).getFirst();
        Map<String, Object> strippedMain = stripped.get(mainPath).getFirst();
        assertFalse(strippedSub.containsKey(SourceStatisticsSerializer.columnValueCountKey("val")));
        assertEquals(2L, strippedSub.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertFalse(strippedMain.containsKey(SourceStatisticsSerializer.columnValueCountKey("val")));
        assertFalse(strippedMain.containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    public void testPinnedReadsSameFileMergesDropRowCount() {
        String path = "s3://bucket/shared.parquet";
        ExternalRelation relation = unionByNamePinnedRelation(path);
        Map<String, EsqlSession.PinnedColumns> pinnedReads = new HashMap<>();
        EsqlSession.collectPinnedReads(relation, true, pinnedReads);
        EsqlSession.collectPinnedReads(relation, false, pinnedReads);
        assertEquals(Map.of(path, new EsqlSession.PinnedColumns(Set.of("val"), true)), pinnedReads);
    }

    private static ExternalRelation unionByNamePinnedRelation(String path) {
        List<Attribute> schema = List.of(new ReferenceAttribute(EMPTY, "val", DataType.DOUBLE));
        ExternalSchema readSchema = new ExternalSchema(ExternalSchema.fieldsOf(schema));
        Map<String, Object> config = Map.of("schema_resolution", "union_by_name");
        return new ExternalRelation(
            EMPTY,
            path,
            new SimpleSourceMetadata(ExternalSchema.fieldsOf(schema), "parquet", path, null, null, Map.of(), config),
            schema,
            GlobExpander.fileListOf(List.of(new StorageEntry(StoragePath.of(path), 100, Instant.EPOCH)), path),
            Map.of(StoragePath.of(path), new SchemaReconciliation.FileSchemaInfo(readSchema, null, null, Map.of("val", DataType.LONG)))
        );
    }

    private static Map<String, Object> pinnedValContribution() {
        return Map.of(
            ExternalStats.MTIME_MILLIS_KEY,
            0L,
            SourceStatisticsSerializer.STATS_ROW_COUNT,
            2L,
            SourceStatisticsSerializer.columnValueCountKey("val"),
            2L,
            SourceStatisticsSerializer.columnNullCountKey("val"),
            0L,
            SourceStatisticsSerializer.columnMinKey("val"),
            1L,
            SourceStatisticsSerializer.columnMaxKey("val"),
            2L
        );
    }

    public void testShouldRetryConcreteTimeSeriesResolution() {
        assertTrue(
            EsqlSession.shouldRetryConcreteTimeSeriesResolution(
                IndexMode.TIME_SERIES,
                IndexResolution.empty("logs"),
                new IndexPattern(EMPTY, "logs")
            )
        );
    }

    public void testShouldNotRetryWildcardTimeSeriesResolution() {
        assertFalse(
            EsqlSession.shouldRetryConcreteTimeSeriesResolution(
                IndexMode.TIME_SERIES,
                IndexResolution.empty("logs*"),
                new IndexPattern(EMPTY, "logs*")
            )
        );
    }

    public void testRefineConcreteTimeSeriesResolutionReturnsHelpfulError() {
        IndexResolution resolution = EsqlSession.refineConcreteTimeSeriesResolution(
            new IndexPattern(EMPTY, "logs"),
            IndexResolution.empty("logs"),
            resolvedIndex("logs")
        );

        MappingException e = expectThrows(MappingException.class, resolution::get);
        assertThat(e.getMessage(), containsString("[logs] is not a time series index. Use FROM command instead"));
    }

    public void testRefineConcreteTimeSeriesResolutionKeepsOriginalFailures() {
        FieldCapabilitiesFailure failure = new FieldCapabilitiesFailure(new String[] { "logs" }, new ElasticsearchException("boom"));
        IndexResolution originalResolution = IndexResolution.valid(
            new EsIndex("logs", Map.of(), Map.of(), Map.of(), Map.of()),
            Set.of(),
            Map.of("remote", List.of(failure))
        );

        IndexResolution resolution = EsqlSession.refineConcreteTimeSeriesResolution(
            new IndexPattern(EMPTY, "logs"),
            originalResolution,
            IndexResolution.empty("logs")
        );

        assertThat(resolution, sameInstance(originalResolution));
    }

    public void testExtractExternalSourceSpecsThrowsOnNonLiteralTablePath() {
        // After parameter substitution at parse time, every UnresolvedExternalRelation tablePath is
        // expected to be a non-null Literal. extractExternalSourceSpecs fails closed with
        // IllegalStateException rather than silently dropping the relation from the resulting list.
        Source source = Source.EMPTY;
        Expression nonLiteral = new UnresolvedAttribute(source, "?param");
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(source, nonLiteral, new HashMap<>());

        IllegalStateException ex = expectThrows(IllegalStateException.class, () -> EsqlSession.extractExternalSourceSpecs(relation));
        assertThat(ex.getMessage(), containsString("UnresolvedExternalRelation tablePath is not a non-null Literal"));
    }

    public void testExtractExternalSourceSpecsHandlesLiteralTablePath() {
        // Positive case: a Literal-tablePath relation produces one read of that path under the relation's config.
        Source source = Source.EMPTY;
        Expression tablePath = Literal.keyword(source, "s3://bucket/table");
        Map<String, Object> config = new HashMap<>();
        config.put("region", "us-east-1");
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(source, tablePath, config);

        assertThat(EsqlSession.extractExternalSourceSpecs(relation), equalTo(List.of(new ExternalSourceSpec("s3://bucket/table", config))));
    }

    /**
     * Two datasets over one resource that read it <em>differently</em> are two specs, and both must survive to the
     * resolver: one bucket read as CSV and as TSV yields different columns. Keyed by
     * the resource alone, the second relation's configuration overwrote the first and both relations then resolved
     * against whichever was visited last.
     */
    public void testOneResourceReadTwoWaysKeepsBothConfigurations() {
        String path = "s3://bucket/sales";
        Map<String, Object> asCsv = configWith("format", "csv");
        Map<String, Object> asTsv = configWith("format", "tsv");

        List<ExternalSourceSpec> specs = EsqlSession.extractExternalSourceSpecs(twoRelationsOnOnePath(path, asCsv, asTsv));

        assertThat("two specs over one resource must both survive", specs, hasSize(2));
        assertThat(specs, equalTo(List.of(new ExternalSourceSpec(path, asCsv), new ExternalSourceSpec(path, asTsv))));
    }

    /** One resource read the same way twice is one spec, so the two relations share a listing and a schema. */
    public void testOneResourceReadOneWayTwiceCollapsesToOneSpec() {
        String path = "s3://bucket/sales";

        List<ExternalSourceSpec> specs = EsqlSession.extractExternalSourceSpecs(
            twoRelationsOnOnePath(path, configWith("format", "csv"), configWith("format", "csv"))
        );

        assertThat("equal configurations are one spec", specs, equalTo(List.of(new ExternalSourceSpec(path, configWith("format", "csv")))));
    }

    /**
     * Two datasets over one resource are two specs even when only their {@code _dataset_context} differs. The context
     * does not change which bytes are read, but {@code ExternalSourceResolver} annotates a classified failure with it,
     * so collapsing the two would report one dataset's failure under the other's name.
     */
    public void testTwoDatasetsOverOneResourceAreTwoSpecs() {
        String path = "s3://bucket/sales";
        Map<String, Object> first = configWith("format", "csv");
        first.put(ExternalSourceResolver.DATASET_CONTEXT_KEY, Map.of("dataset", "a", "datasource", "src", "type", "s3"));
        Map<String, Object> second = configWith("format", "csv");
        second.put(ExternalSourceResolver.DATASET_CONTEXT_KEY, Map.of("dataset", "b", "datasource", "src", "type", "s3"));
        assertThat("the two configs must be unequal as maps, or this test proves nothing", first, not(equalTo(second)));

        List<ExternalSourceSpec> specs = EsqlSession.extractExternalSourceSpecs(twoRelationsOnOnePath(path, first, second));

        assertThat(
            "two named datasets are two specs",
            specs,
            equalTo(List.of(new ExternalSourceSpec(path, first), new ExternalSourceSpec(path, second)))
        );
    }

    /** Different paths never compare, however far their configurations diverge. */
    public void testExtractExternalSourceSpecsKeepsDistinctPathsApart() {
        UnresolvedExternalRelation left = new UnresolvedExternalRelation(
            EMPTY,
            Literal.keyword(EMPTY, "s3://bucket/left"),
            configWith("format", "csv")
        );
        UnresolvedExternalRelation right = new UnresolvedExternalRelation(
            EMPTY,
            Literal.keyword(EMPTY, "s3://bucket/right"),
            configWith("format", "ndjson")
        );

        List<ExternalSourceSpec> specs = EsqlSession.extractExternalSourceSpecs(new UnionAll(EMPTY, List.of(left, right), List.of()));

        assertThat(specs.stream().map(ExternalSourceSpec::path).toList(), equalTo(List.of("s3://bucket/left", "s3://bucket/right")));
    }

    private static Map<String, Object> configWith(String key, Object value) {
        Map<String, Object> config = new HashMap<>();
        config.put(key, value);
        return config;
    }

    private static LogicalPlan twoRelationsOnOnePath(String path, Map<String, Object> left, Map<String, Object> right) {
        return new UnionAll(
            EMPTY,
            List.of(
                new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), left),
                new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), right)
            ),
            List.of()
        );
    }

    public void testComputeLookupJoinIndexScope() {
        {
            // joining to on a local cluster
            var plan = TEST_PARSER.parseQuery("FROM index | LOOKUP JOIN lookup ON key | KEEP f1,f2,f3");
            var resolution = createIndexResolution("index");
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
        }
        {
            // joining on a remote cluster
            var plan = TEST_PARSER.parseQuery("FROM remote:index | LOOKUP JOIN lookup ON key | KEEP f1,f2,f3");
            var resolution = createIndexResolution("remote:index");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote")));
        }
        {
            // joining to a row: a ROW has no index relation but produces data on the coordinator, so the lookup index must
            // be resolved on the local (coordinating) cluster
            var plan = TEST_PARSER.parseQuery("ROW key=1 | LOOKUP JOIN lookup ON key");
            var resolution = createIndexResolution();
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
        }
        {
            // main-query join over a union of a remote index and a ROW: both local and remote cluster are in scope
            var plan = TEST_PARSER.parseQuery("FROM remote:index, (ROW key=1) | LOOKUP JOIN lookup ON key");
            var resolution = createIndexResolution("remote:index");
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, "remote"))
            );
        }
        {
            // join nested inside a ROW subquery: only the local cluster is in scope
            var plan = TEST_PARSER.parseQuery("FROM remote:index, (ROW key=1 | LOOKUP JOIN lookup ON key)");
            var resolution = createIndexResolution("remote:index");
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
        }
        {
            // join nested inside a subquery on remote index: only remote cluster is in scope
            var plan = TEST_PARSER.parseQuery("FROM (ROW key=1), (FROM remote:index | LOOKUP JOIN lookup ON key)");
            var resolution = createIndexResolution("remote:index");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote")));
        }
        {
            // multiple joins
            var plan = TEST_PARSER.parseQuery("""
                FROM index
                | LOOKUP JOIN lookup-1 ON key
                | LOOKUP JOIN lookup-2 ON key""");
            var resolution = createIndexResolution("index");
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup-1", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup-2", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
        }
        {
            // joining in subqueries
            var plan = TEST_PARSER.parseQuery("""
                FROM (FROM data | LOOKUP JOIN lookup-0 ON key),
                     (FROM remote-1:data | LOOKUP JOIN lookup-1 ON key),
                     (FROM remote-2:data | LOOKUP JOIN lookup-2 ON key)
                | LOOKUP JOIN lookup-3 ON key
                | KEEP key, cluster, location
                | SORT key
                """);
            var resolution = createIndexResolution("data", "remote-1:data", "remote-2:data");
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup-0", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup-1", resolution), equalTo(Set.of("remote-1")));
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup-2", resolution), equalTo(Set.of("remote-2")));
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup-3", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, "remote-1", "remote-2"))
            );
        }
        {
            // joining same lookup from differently scoped subqueries
            var plan = TEST_PARSER.parseQuery("""
                FROM (FROM remote-1:data | LOOKUP JOIN lookup ON key),
                     (FROM remote-2:data | LOOKUP JOIN lookup ON key)
                | KEEP key, cluster, location
                | SORT key
                """);
            var resolution = createIndexResolution("remote-1:data", "remote-2:data");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote-1", "remote-2")));
        }
    }

    public void testComputeLookupJoinIndexScopeWhereInSubquery() {

        {
            // LOOKUP JOIN inside IN subquery on a local index
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("FROM main | WHERE x IN (FROM sub | LOOKUP JOIN lookup ON x)"));
            var resolution = createIndexResolution("main", "sub");
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
        }
        {
            // LOOKUP JOIN inside IN subquery on a remote index
            var plan = InSubqueryResolver.resolve(
                TEST_PARSER.parseQuery("FROM main | WHERE x IN (FROM remote:sub | LOOKUP JOIN lookup ON x)")
            );
            var resolution = createIndexResolution("main", "remote:sub");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote")));
        }
        {
            // LOOKUP JOIN at top level AND inside IN subquery — scope is the union of both sources
            var plan = InSubqueryResolver.resolve(
                TEST_PARSER.parseQuery("FROM main | LOOKUP JOIN lookup ON x | WHERE x IN (FROM remote:sub | LOOKUP JOIN lookup ON x)")
            );
            var resolution = createIndexResolution("main", "remote:sub");
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, "remote"))
            );
        }
        {
            // LOOKUP JOIN in the main query AFTER a WHERE whose IN subquery is a ROW — the ROW is a row filter that does not
            // feed the lookup, so the scope is the outer source only and the local cluster is NOT added
            var plan = InSubqueryResolver.resolve(
                TEST_PARSER.parseQuery("FROM remote:main | WHERE x IN (ROW x = 1) | LOOKUP JOIN lookup ON x")
            );
            var resolution = createIndexResolution("remote:main");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote")));
        }
        {
            // LOOKUP JOIN in the main query AFTER a WHERE whose IN subquery reads from another remote — that remote is a row
            // filter source, not a lookup source, so the scope is the outer source only
            var plan = InSubqueryResolver.resolve(
                TEST_PARSER.parseQuery("FROM remote:main | WHERE x IN (FROM other:sub) | LOOKUP JOIN lookup ON x")
            );
            var resolution = createIndexResolution("remote:main", "other:sub");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote")));
        }
    }

    /**
     * Exercises {@link EsqlSession#computeLookupJoinIndexScope} on mixed shapes that combine FROM subqueries, WHERE IN
     * subqueries and nested IN subqueries, each referencing different local/remote clusters. The key invariant is that a
     * lookup is scoped to the clusters that actually feed rows into it (the data-bearing left spine), never to the source of
     * a sibling FROM-union branch nor to an IN subquery used only as a row filter.
     */
    public void testComputeLookupJoinIndexScopeMixedSubqueries() {

        {
            // FROM subquery has a WHERE IN subquery, the LOOKUP JOIN sits AFTER that WHERE inside the same FROM subquery.
            // The lookup reads from remote-1 (the FROM subquery's own source); neither the IN-filter source remote-2 nor the
            // sibling FROM-union branch remote-3 feed it.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM (FROM remote-1:a | WHERE x IN (FROM remote-2:b) | LOOKUP JOIN lookup ON x),
                     (FROM remote-3:c)
                """));
            var resolution = createIndexResolution("remote-1:a", "remote-2:b", "remote-3:c");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote-1")));
        }
        {
            // FROM subquery has a WHERE IN subquery, the LOOKUP JOIN sits INSIDE that IN subquery. The lookup reads from
            // remote-2 (the IN subquery's source) only.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM (FROM remote-1:a | WHERE x IN (FROM remote-2:b | LOOKUP JOIN lookup ON x)),
                     (FROM remote-3:c)
                """));
            var resolution = createIndexResolution("remote-1:a", "remote-2:b", "remote-3:c");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote-2")));
        }
        {
            // The WHERE IN subquery is itself a union of two FROM subqueries, each carrying its own LOOKUP JOIN. The scope is
            // the union of the two subquery sources; the outer local index `main` is only a filtered source, not a lookup one.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM main
                | WHERE x IN (FROM (FROM remote-1:a | LOOKUP JOIN lookup ON x),
                                   (FROM remote-2:b | LOOKUP JOIN lookup ON x))
                """));
            var resolution = createIndexResolution("main", "remote-1:a", "remote-2:b");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote-1", "remote-2")));
        }
        {
            // The WHERE IN subquery is a union of two FROM subqueries, but the LOOKUP JOIN sits in the main query AFTER the
            // WHERE. The lookup reads only from the outer source remote-0; the IN-filter sources remote-1/remote-2 are excluded.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM remote-0:main
                | WHERE x IN (FROM (FROM remote-1:a), (FROM remote-2:b))
                | LOOKUP JOIN lookup ON x
                """));
            var resolution = createIndexResolution("remote-0:main", "remote-1:a", "remote-2:b");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote-0")));
        }
        {
            // Nested IN subqueries (outer IN -> inner IN), the LOOKUP JOIN sits INSIDE the innermost subquery. The lookup reads
            // from remote-2 only; the intermediate remote-1 and the outermost remote-0 are filter sources.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM remote-0:main
                | WHERE x IN (FROM remote-1:a | WHERE y IN (FROM remote-2:b | LOOKUP JOIN lookup ON y))
                """));
            var resolution = createIndexResolution("remote-0:main", "remote-1:a", "remote-2:b");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote-2")));
        }
        {
            // Nested IN subqueries, the LOOKUP JOIN sits AFTER the inner WHERE but inside the outer IN subquery. The lookup
            // reads from remote-1 (the outer IN subquery's own source); the inner IN-filter source remote-2 and the outermost
            // remote-0 are excluded.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM remote-0:main
                | WHERE x IN (FROM remote-1:a | WHERE y IN (FROM remote-2:b) | LOOKUP JOIN lookup ON y)
                """));
            var resolution = createIndexResolution("remote-0:main", "remote-1:a", "remote-2:b");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote-1")));
        }
        {
            // Everything at once: a FROM-union whose first branch carries a LOOKUP JOIN (local), a WHERE IN subquery carrying
            // another LOOKUP JOIN (remote-2), and a top-level LOOKUP JOIN after the WHERE. The top-level lookup reads from the
            // whole FROM-union (local + remote-1). The scope is the union of all three lookups' data sources.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM (FROM local-main | LOOKUP JOIN lookup ON x),
                     (FROM remote-1:b)
                | WHERE x IN (FROM remote-2:c | LOOKUP JOIN lookup ON x)
                | LOOKUP JOIN lookup ON x
                """));
            var resolution = createIndexResolution("local-main", "remote-1:b", "remote-2:c");
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, "remote-1", "remote-2"))
            );
        }
    }

    /**
     * The subquery of a {@code LEFT OUTER JOIN} is a separate query that the coordinator runs and replaces with its result, so
     * a {@code LOOKUP JOIN} after the join is scoped to the clusters of the join's left input only.
     */
    public void testComputeLookupJoinIndexScopeLeftOuterJoinSubquery() {
        assumeTrue("requires snapshot builds", new EsqlConfig(TEST_FUNCTION_REGISTRY).isDevVersion());

        {
            // LOOKUP JOIN after the JOIN: the subquery's cluster remote-2 does not feed it
            var plan = TEST_PARSER.parseQuery("""
                FROM remote-1:main
                | LEFT OUTER JOIN (FROM remote-2:sub) ON x
                | LOOKUP JOIN lookup ON x""");
            var resolution = createIndexResolution("remote-1:main", "remote-2:sub");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote-1")));
        }
        {
            // LOOKUP JOIN inside the JOIN subquery: scoped to the subquery's own cluster
            var plan = TEST_PARSER.parseQuery("""
                FROM remote-1:main
                | LEFT OUTER JOIN (FROM remote-2:sub | LOOKUP JOIN lookup ON x) ON x""");
            var resolution = createIndexResolution("remote-1:main", "remote-2:sub");
            assertThat(EsqlSession.computeLookupJoinIndexScope(plan, "lookup", resolution), equalTo(Set.of("remote-2")));
        }
    }

    public void testComputeEnrichScope() {
        {
            // enrich on a local index
            var plan = TEST_PARSER.parseQuery("FROM index | ENRICH policy ON key");
            var resolution = createIndexResolution("index");
            assertThat(
                EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
        }
        {
            // enrich on a remote index
            var plan = TEST_PARSER.parseQuery("FROM remote:index | ENRICH policy ON key");
            var resolution = createIndexResolution("remote:index");
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution), equalTo(Set.of("remote")));
        }
        {
            // enrich on a row: a ROW has no index relation but produces data on the coordinator, so the policy must be
            // resolved on the local (coordinating) cluster
            var plan = TEST_PARSER.parseQuery("ROW key=1 | ENRICH policy ON key");
            var resolution = createIndexResolution();
            assertThat(
                EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
        }
        {
            // main-query enrich over a union of a remote index and a ROW: both local and remote cluster are in scope
            var plan = TEST_PARSER.parseQuery("FROM remote:index, (ROW key=1) | ENRICH policy ON key");
            var resolution = createIndexResolution("remote:index");
            assertThat(
                EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, "remote"))
            );
        }
        {
            // enrich nested inside a ROW subquery branch: only the local cluster is in scope
            var plan = TEST_PARSER.parseQuery("FROM remote:index, (ROW key=1 | ENRICH policy ON key)");
            var resolution = createIndexResolution("remote:index");
            assertThat(
                EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
        }
        {
            // enrich nested inside a subquery branch on a remote index: only the remote cluster is in scope
            var plan = TEST_PARSER.parseQuery("FROM (ROW key=1), (FROM remote:index | ENRICH policy ON key)");
            var resolution = createIndexResolution("remote:index");
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution), equalTo(Set.of("remote")));
        }
        {
            // multiple enriches over the same local source
            var plan = TEST_PARSER.parseQuery("""
                FROM index
                | ENRICH policy-1 ON key
                | ENRICH policy-2 ON key""");
            var resolution = createIndexResolution("index");
            assertThat(
                EsqlSession.computeEnrichScope(enrichNamed(plan, "policy-1"), resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
            assertThat(
                EsqlSession.computeEnrichScope(enrichNamed(plan, "policy-2"), resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
        }
        {
            // enriches in FROM subqueries, plus one in the main query after the union
            var plan = TEST_PARSER.parseQuery("""
                FROM (FROM data | ENRICH policy-0 ON key),
                     (FROM remote-1:data | ENRICH policy-1 ON key),
                     (FROM remote-2:data | ENRICH policy-2 ON key)
                | ENRICH policy-3 ON key
                | KEEP key, cluster, location
                | SORT key
                """);
            var resolution = createIndexResolution("data", "remote-1:data", "remote-2:data");
            assertThat(
                EsqlSession.computeEnrichScope(enrichNamed(plan, "policy-0"), resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy-1"), resolution), equalTo(Set.of("remote-1")));
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy-2"), resolution), equalTo(Set.of("remote-2")));
            assertThat(
                EsqlSession.computeEnrichScope(enrichNamed(plan, "policy-3"), resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, "remote-1", "remote-2"))
            );
        }
    }

    public void testComputeEnrichScopeWhereInSubquery() {

        {
            // ENRICH inside IN subquery on a local index
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("FROM main | WHERE x IN (FROM sub | ENRICH policy ON x)"));
            var resolution = createIndexResolution("main", "sub");
            assertThat(
                EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
        }
        {
            // ENRICH inside IN subquery on a remote index
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("FROM main | WHERE x IN (FROM remote:sub | ENRICH policy ON x)"));
            var resolution = createIndexResolution("main", "remote:sub");
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution), equalTo(Set.of("remote")));
        }
        {
            // ENRICH at top level AND inside the IN subquery: each is scoped independently to its own feeding source
            var plan = InSubqueryResolver.resolve(
                TEST_PARSER.parseQuery("FROM main | ENRICH policy-a ON x | WHERE x IN (FROM remote:sub | ENRICH policy-b ON x)")
            );
            var resolution = createIndexResolution("main", "remote:sub");
            assertThat(
                EsqlSession.computeEnrichScope(enrichNamed(plan, "policy-a"), resolution),
                equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY))
            );
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy-b"), resolution), equalTo(Set.of("remote")));
        }
        {
            // ENRICH in the main query AFTER a WHERE whose IN subquery is a ROW - the ROW is a row filter that does not feed
            // the enrich, so the scope is the outer source only and the local cluster is NOT added
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("FROM remote:main | WHERE x IN (ROW x = 1) | ENRICH policy ON x"));
            var resolution = createIndexResolution("remote:main");
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution), equalTo(Set.of("remote")));
        }
        {
            // ENRICH in the main query AFTER a WHERE whose IN subquery reads from another remote - that remote is a row
            // filter source, not an enrich source, so the scope is the outer source only
            var plan = InSubqueryResolver.resolve(
                TEST_PARSER.parseQuery("FROM remote:main | WHERE x IN (FROM other:sub) | ENRICH policy ON x")
            );
            var resolution = createIndexResolution("remote:main", "other:sub");
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution), equalTo(Set.of("remote")));
        }
        {
            // same policy name in both the outer query and inside the IN subquery: each occurrence at its own source position
            // gets an independent scope — outer sees the local source, the IN subquery's occurrence sees the remote source.
            var plan = InSubqueryResolver.resolve(
                TEST_PARSER.parseQuery("FROM main | ENRICH policy-all ON x | WHERE x IN (FROM remote:sub | ENRICH policy-all ON x)")
            );
            var resolution = createIndexResolution("main", "remote:sub");
            List<Enrich> allPolicyAlls = enrichesNamed(plan, "policy-all");
            assertThat(allPolicyAlls, hasSize(2));
            assertThat(
                allPolicyAlls.stream().map(e -> EsqlSession.computeEnrichScope(e, resolution)).collect(toSet()),
                equalTo(Set.of(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY), Set.of("remote")))
            );
        }
    }

    /**
     * Exercises {@link EsqlSession#computeEnrichScope} on mixed shapes that combine FROM subqueries and WHERE IN subqueries,
     * mirroring {@link #testComputeLookupJoinIndexScopeMixedSubqueries}. The key invariant is that an ENRICH is scoped to the
     * clusters that actually feed rows into it, never to the source of a sibling FROM-union branch nor to an IN subquery used
     * only as a row filter.
     */
    public void testComputeEnrichScopeMixedSubqueries() {

        {
            // FROM subquery has a WHERE IN subquery, the ENRICH sits AFTER that WHERE inside the same FROM subquery. It reads
            // from remote-1 (the FROM subquery's own source); neither the IN-filter source remote-2 nor the sibling FROM-union
            // branch remote-3 feed it.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM (FROM remote-1:a | WHERE x IN (FROM remote-2:b) | ENRICH policy ON x),
                     (FROM remote-3:c)
                """));
            var resolution = createIndexResolution("remote-1:a", "remote-2:b", "remote-3:c");
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution), equalTo(Set.of("remote-1")));
        }
        {
            // FROM subquery has a WHERE IN subquery, the ENRICH sits INSIDE that IN subquery. It reads from remote-2 (the IN
            // subquery's source) only.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM (FROM remote-1:a | WHERE x IN (FROM remote-2:b | ENRICH policy ON x)),
                     (FROM remote-3:c)
                """));
            var resolution = createIndexResolution("remote-1:a", "remote-2:b", "remote-3:c");
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution), equalTo(Set.of("remote-2")));
        }
        {
            // The WHERE IN subquery is a union of two FROM subqueries, but the ENRICH sits in the main query AFTER the WHERE.
            // It reads only from the outer source remote-0; the IN-filter sources remote-1/remote-2 are excluded.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM remote-0:main
                | WHERE x IN (FROM (FROM remote-1:a), (FROM remote-2:b))
                | ENRICH policy ON x
                """));
            var resolution = createIndexResolution("remote-0:main", "remote-1:a", "remote-2:b");
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution), equalTo(Set.of("remote-0")));
        }
        {
            // Nested IN subqueries (outer IN -> inner IN), the ENRICH sits INSIDE the innermost subquery. It reads from
            // remote-2 only; the intermediate remote-1 and the outermost remote-0 are filter sources.
            var plan = InSubqueryResolver.resolve(TEST_PARSER.parseQuery("""
                FROM remote-0:main
                | WHERE x IN (FROM remote-1:a | WHERE y IN (FROM remote-2:b | ENRICH policy ON y))
                """));
            var resolution = createIndexResolution("remote-0:main", "remote-1:a", "remote-2:b");
            assertThat(EsqlSession.computeEnrichScope(enrichNamed(plan, "policy"), resolution), equalTo(Set.of("remote-2")));
        }
    }

    public void testComputeLookupJoinIndexScopeEqlSource() {
        String local = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
        for (String eqlPattern : List.of("events", "remote:events")) {
            String eql = "EQL " + eqlPattern + " \"process where true\"";
            var resolution = createIndexResolution(eqlPattern, "remote:index");
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(TEST_PARSER.parseQuery(eql + " | LOOKUP JOIN lookup ON key"), "lookup", resolution),
                equalTo(Set.of(local))
            );
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(
                    TEST_PARSER.parseQuery("FROM remote:index, (" + eql + ") | LOOKUP JOIN lookup ON key"),
                    "lookup",
                    resolution
                ),
                equalTo(Set.of(local, "remote"))
            );
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(
                    TEST_PARSER.parseQuery("FROM remote:index, (" + eql + " | LOOKUP JOIN lookup ON key)"),
                    "lookup",
                    resolution
                ),
                equalTo(Set.of(local))
            );
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(
                    InSubqueryResolver.resolve(
                        TEST_PARSER.parseQuery("FROM remote:index | WHERE key IN (" + eql + " | LOOKUP JOIN lookup ON key | KEEP key)")
                    ),
                    "lookup",
                    resolution
                ),
                equalTo(Set.of(local))
            );
            assertThat(
                EsqlSession.computeLookupJoinIndexScope(
                    InSubqueryResolver.resolve(
                        TEST_PARSER.parseQuery("FROM remote:index | WHERE key IN (" + eql + " | KEEP key) | LOOKUP JOIN lookup ON key")
                    ),
                    "lookup",
                    resolution
                ),
                equalTo(Set.of("remote"))
            );
        }
    }

    public void testComputeEnrichScopeEqlSource() {
        String local = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
        for (String eqlPattern : List.of("events", "remote:events")) {
            String eql = "EQL " + eqlPattern + " \"process where true\"";
            var resolution = createIndexResolution(eqlPattern, "remote:index");
            assertThat(
                EsqlSession.computeEnrichScope(
                    enrichNamed(TEST_PARSER.parseQuery(eql + " | ENRICH _remote:policy ON key"), "policy"),
                    resolution
                ),
                equalTo(Set.of(local))
            );
            assertThat(
                EsqlSession.computeEnrichScope(
                    enrichNamed(TEST_PARSER.parseQuery("FROM remote:index, (" + eql + ") | ENRICH _remote:policy ON key"), "policy"),
                    resolution
                ),
                equalTo(Set.of(local, "remote"))
            );
            assertThat(
                EsqlSession.computeEnrichScope(
                    enrichNamed(TEST_PARSER.parseQuery("FROM remote:index, (" + eql + " | ENRICH _remote:policy ON key)"), "policy"),
                    resolution
                ),
                equalTo(Set.of(local))
            );
            String enrichInsideSubquery = "FROM remote:index | WHERE key IN (" + eql + " | ENRICH _remote:policy ON key | KEEP key)";
            assertThat(
                EsqlSession.computeEnrichScope(
                    enrichNamed(InSubqueryResolver.resolve(TEST_PARSER.parseQuery(enrichInsideSubquery)), "policy"),
                    resolution
                ),
                equalTo(Set.of(local))
            );
            String enrichAfterSubquery = "FROM remote:index | WHERE key IN (" + eql + " | KEEP key) | ENRICH _remote:policy ON key";
            assertThat(
                EsqlSession.computeEnrichScope(
                    enrichNamed(InSubqueryResolver.resolve(TEST_PARSER.parseQuery(enrichAfterSubquery)), "policy"),
                    resolution
                ),
                equalTo(Set.of("remote"))
            );
        }
    }

    /**
     * A dataset is read on the local cluster only, so a LOOKUP JOIN over one resolves its lookup index on the local cluster.
     * The scope is checked after {@link EsqlCCSUtils#onlyRunning}, as the lookup index resolution uses it: an index read
     * anywhere in the query, such as in an IN subquery, registers its cluster, and from then on {@code onlyRunning} no longer
     * falls back to the local cluster for an empty scope.
     */
    public void testComputeLookupJoinIndexScopeDatasetSource() {
        String local = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
        {
            // the IN subquery reads a local index, which registers the local cluster
            var plan = parseWithDataset("""
                FROM employees_ds
                | LOOKUP JOIN teams_lookup ON emp_no
                | WHERE emp_no IN (FROM employees_idx | KEEP emp_no)
                | KEEP emp_no, team""");
            var resolution = createIndexResolution("employees_idx");
            assertThat(lookupIndexScope(plan, "teams_lookup", resolution), equalTo(Set.of(local)));
        }
        {
            // the IN subquery reads a remote index, which registers the remote cluster but does not feed the join
            var plan = parseWithDataset("""
                FROM employees_ds
                | WHERE emp_no IN (FROM remote:employees_idx | KEEP emp_no)
                | LOOKUP JOIN teams_lookup ON emp_no""");
            var resolution = createIndexResolution("remote:employees_idx");
            assertThat(lookupIndexScope(plan, "teams_lookup", resolution), equalTo(Set.of(local)));
        }
        {
            // the query reads no index and registers no cluster, so onlyRunning falls back to the local cluster
            var plan = parseWithDataset("FROM employees_ds | LOOKUP JOIN teams_lookup ON emp_no");
            var resolution = createIndexResolution();
            assertThat(lookupIndexScope(plan, "teams_lookup", resolution), equalTo(Set.of(local)));
        }
        {
            // the dataset is only read by the IN subquery, so it does not feed the join
            var plan = parseWithDataset("""
                FROM remote:employees_idx
                | WHERE emp_no IN (FROM employees_ds | KEEP emp_no)
                | LOOKUP JOIN teams_lookup ON emp_no""");
            var resolution = createIndexResolution("remote:employees_idx");
            assertThat(lookupIndexScope(plan, "teams_lookup", resolution), equalTo(Set.of("remote")));
        }
        {
            // a union of a remote index and a dataset feeds the join from both clusters
            var plan = parseWithDataset("FROM remote:employees_idx, (FROM employees_ds) | LOOKUP JOIN teams_lookup ON emp_no");
            var resolution = createIndexResolution("remote:employees_idx");
            assertThat(lookupIndexScope(plan, "teams_lookup", resolution), equalTo(Set.of(local, "remote")));
        }
    }

    /**
     * A dataset is read on the local cluster only, so an ENRICH over one is scoped to the local cluster. The ENRICH counterpart
     * of {@link #testComputeLookupJoinIndexScopeDatasetSource}, checked through {@link EsqlSession#computeEnrichScopes}, which
     * applies {@link EsqlCCSUtils#onlyRunning}. An {@code ENRICH _remote:} policy is resolved on this scope alone: when an IN
     * subquery read a local index, the empty scope failed the query with "remote clusters are unavailable" instead of the error
     * that rejects a remote ENRICH after a dataset.
     */
    public void testComputeEnrichScopeDatasetSource() {
        String local = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
        {
            // the IN subquery reads a local index, which registers the local cluster
            var plan = parseWithDataset("""
                FROM employees_ds
                | ENRICH _remote:policy ON emp_no
                | WHERE emp_no IN (FROM employees_idx | KEEP emp_no)""");
            var resolution = createIndexResolution("employees_idx");
            assertThat(enrichScope(plan, resolution), equalTo(Set.of(local)));
        }
        {
            // the IN subquery reads a remote index, which registers the remote cluster but does not feed the enrich; the policy
            // is then not looked up locally, see AnalyzerExternalTests#testRemoteEnrichWithUnresolvedPolicyAfterDatasetIsRejected
            var plan = parseWithDataset("""
                FROM employees_ds
                | ENRICH _remote:policy ON emp_no
                | WHERE emp_no IN (FROM remote:employees_idx | KEEP emp_no)""");
            var resolution = createIndexResolution("remote:employees_idx");
            assertThat(enrichScope(plan, resolution), equalTo(Set.of(local)));
        }
        {
            // the query reads no index and registers no cluster, so onlyRunning falls back to the local cluster
            var plan = parseWithDataset("FROM employees_ds | ENRICH _remote:policy ON emp_no");
            var resolution = createIndexResolution();
            assertThat(enrichScope(plan, resolution), equalTo(Set.of(local)));
        }
        {
            // a union of a remote index and a dataset feeds the enrich from both clusters
            var plan = parseWithDataset("FROM remote:employees_idx, (FROM employees_ds) | ENRICH _remote:policy ON emp_no");
            var resolution = createIndexResolution("remote:employees_idx");
            assertThat(enrichScope(plan, resolution), equalTo(Set.of(local, "remote")));
        }
    }

    /**
     * The lookup index scope as {@code EsqlSession#preAnalyzeLookupIndex} computes it: the clusters that feed the join,
     * filtered through {@link EsqlCCSUtils#onlyRunning} with the clusters the index resolution registered.
     */
    private static Set<String> lookupIndexScope(LogicalPlan plan, String lookupIndex, Map<IndexPattern, IndexResolution> resolution) {
        EsqlExecutionInfo executionInfo = executionInfoWithClusters(resolution);
        return EsqlCCSUtils.onlyRunning(executionInfo, EsqlSession.computeLookupJoinIndexScope(plan, lookupIndex, resolution));
    }

    /**
     * The scope of the single ENRICH named {@code policy} in {@code plan}, as {@link EsqlSession#computeEnrichScopes} computes it
     * with the clusters the index resolution registered.
     */
    private static Set<String> enrichScope(LogicalPlan plan, Map<IndexPattern, IndexResolution> resolution) {
        Enrich enrich = enrichNamed(plan, "policy");
        EsqlExecutionInfo executionInfo = executionInfoWithClusters(resolution);
        return EsqlSession.computeEnrichScopes(List.of(enrich), resolution, executionInfo).get(enrich.source());
    }

    /**
     * An {@link EsqlExecutionInfo} with the clusters of {@code resolution} registered, as the main index resolution does.
     */
    private static EsqlExecutionInfo executionInfoWithClusters(Map<IndexPattern, IndexResolution> resolution) {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        for (IndexResolution indexResolution : resolution.values()) {
            EsqlCCSUtils.initCrossClusterState(indexResolution, executionInfo);
        }
        return executionInfo;
    }

    /**
     * Parses {@code query} into the plan pre-analysis sees: IN subqueries resolved into joins, as the view resolution does,
     * and {@code FROM employees_ds} rewritten into an {@link UnresolvedExternalRelation}, as the dataset resolution does.
     */
    private static LogicalPlan parseWithDataset(String query) {
        DataSource dataSource = new DataSource("s3_main", "test", null, Map.of());
        Dataset dataset = new Dataset("employees_ds", new DataSourceReference("s3_main"), "s3://bucket/employees.parquet", null, Map.of());
        ProjectMetadata project = ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("s3_main", dataSource)))
            .datasets(Map.of("employees_ds", dataset))
            .build();
        LogicalPlan plan = rewriteDatasetsUnsecured(
            InSubqueryResolver.resolve(TEST_PARSER.parseQuery(query)),
            project,
            TestIndexNameExpressionResolver.newInstance(),
            false
        );
        assertTrue("employees_ds must be rewritten to an external relation", plan.anyMatch(UnresolvedExternalRelation.class::isInstance));
        return plan;
    }

    /**
     * Two distinct {@link Enrich} occurrences can share the exact same {@link Source} today: a view containing an ENRICH is
     * re-parsed independently every time it's referenced, so referencing it from two differently-scoped subquery branches
     * produces two structurally-identical (and therefore {@code Source.equals()}) {@link Enrich} nodes. Parsing the same
     * literal query text twice below reproduces that same-Source collision without needing an actual view.
     * <p>
     * {@link EsqlSession#computeEnrichScopes} unions the two occurrences' scopes rather than letting the second overwrite the
     * first. This also exercises the case where {@link EsqlCCSUtils#onlyRunning} hands back an immutable {@code Set.of(...)}
     * (no cluster tracked yet) for the first occurrence - that value must not be mutated in place once the second,
     * same-Source occurrence is merged into it.
     */
    public void testComputeEnrichScopesUnionsDuplicateSource() {
        var plan1 = TEST_PARSER.parseQuery("ROW key = 1 | ENRICH policy ON key");
        var plan2 = TEST_PARSER.parseQuery("ROW key = 1 | ENRICH policy ON key");
        Enrich enrich1 = enrichNamed(plan1, "policy");
        Enrich enrich2 = enrichNamed(plan2, "policy");
        assertThat(enrich1, not(sameInstance(enrich2)));
        assertThat(enrich1.source(), equalTo(enrich2.source()));

        var resolution = createIndexResolution();
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);

        Map<Source, Set<String>> scopes = EsqlSession.computeEnrichScopes(List.of(enrich1, enrich2), resolution, executionInfo);

        assertThat(scopes.keySet(), hasSize(1));
        assertThat(scopes.get(enrich1.source()), equalTo(Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY)));
    }

    /**
     * Returns the sole {@link Enrich} node with the given (resolved) policy name in {@code plan}, failing if there isn't
     * exactly one - test queries give each ENRICH occurrence under test a distinct policy name to disambiguate it.
     */
    private static Enrich enrichNamed(LogicalPlan plan, String policyName) {
        List<Enrich> matches = enrichesNamed(plan, policyName);
        assertThat(matches, hasSize(1));
        return matches.get(0);
    }

    /**
     * Returns all {@link Enrich} nodes with the given (resolved) policy name in {@code plan}, in post-order traversal order.
     * Use this when the same policy name intentionally appears multiple times (e.g. the same-policy-different-branch tests).
     */
    private static List<Enrich> enrichesNamed(LogicalPlan plan, String policyName) {
        List<Enrich> matches = new ArrayList<>();
        plan.forEachUp(Enrich.class, e -> {
            if (e.resolvedPolicyName().equals(policyName)) {
                matches.add(e);
            }
        });
        return matches;
    }

    private static Map<IndexPattern, IndexResolution> createIndexResolution(String... indices) {
        return Arrays.stream(indices).collect(toMap(index -> new IndexPattern(EMPTY, index), index -> {
            var resolved = Map.of(RemoteClusterAware.splitIndexName(index).getClusterGroupingKey(), List.of(index));
            return IndexResolution.valid(new EsIndex(index, Map.of(), Map.of(), resolved, resolved));
        }));
    }

    /**
     * Wiring test: {@code preAnalyzeExternalSources} must forward the computed
     * {@code pathsRequiringStats} set — always non-null — to {@code ExternalSourceResolver#resolve}.
     * A {@code LIMIT}-shaped plan forwards an empty (defer-everything) set. Uses a capturing fake
     * resolver to assert the argument actually reaches {@code resolve(...)}.
     */
    public void testPreAnalyzeExternalSourcesForwardsEmptySetForLimit() {
        String path = "s3://bucket/data/*.parquet";
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), Map.of());
        LogicalPlan plan = new Limit(EMPTY, new Literal(EMPTY, 10, DataType.INTEGER), relation);

        Set<ExternalSourceSpec> captured = captureSpecsRequiringStats(plan, path);
        assertNotNull("wiring must forward a non-null set", captured);
        assertTrue("LIMIT forwards an empty set (defer everything)", captured.isEmpty());
    }

    /**
     * Wiring test: an ungrouped {@code STATS COUNT(*)} over an external relation forwards a set
     * containing the relation's spec, so the resolver keeps eager all-file stats aggregation for it.
     */
    public void testPreAnalyzeExternalSourcesForwardsSpecForUngroupedStats() {
        String path = "s3://bucket/data/*.parquet";
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), Map.of());
        LogicalPlan plan = new Aggregate(EMPTY, relation, List.of(), List.of());

        assertEquals(Set.of(new ExternalSourceSpec(path, Map.of())), captureSpecsRequiringStats(plan, path));
    }

    /**
     * Wiring test: dashboard-shaped {@code year == DATE_EXTRACT("YEAR", param)} must reach
     * {@code ExternalSourceResolver#resolve} as a folded partition hint, without mutating the
     * unresolved session plan.
     */
    public void testPreAnalyzeExternalSourcesForwardsFoldedDateExtractHints() {
        String path = "s3://bucket/data/*.parquet";
        long ts = Instant.parse("2026-07-13T00:00:00Z").toEpochMilli();
        UnresolvedFunction extractYear = new UnresolvedFunction(
            EMPTY,
            "DATE_EXTRACT",
            List.of(Literal.keyword(EMPTY, "YEAR"), new Literal(EMPTY, ts, DataType.DATETIME))
        );
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), Map.of());
        LogicalPlan plan = new Filter(EMPTY, relation, new Equals(EMPTY, new UnresolvedAttribute(EMPTY, "year"), extractYear));

        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> hints = captureFilterHints(plan, path);
        assertNotNull(hints);
        List<PartitionFilterHintExtractor.PartitionFilterHint> pathHints = hints.get(path);
        assertNotNull(pathHints);
        assertEquals(1, pathHints.size());
        assertEquals("year", pathHints.get(0).columnName());
        assertEquals(PartitionFilterHintExtractor.Operator.EQUALS, pathHints.get(0).operator());
        assertEquals(List.of(2026L), pathHints.get(0).values());
        assertTrue(
            "session plan stays unresolved",
            plan.anyMatch(n -> n instanceof Filter f && f.condition().anyMatch(UnresolvedFunction.class::isInstance))
        );
    }

    /**
     * Same fold path as {@link #testPreAnalyzeExternalSourcesForwardsFoldedDateExtractHints},
     * with unary {@code YEAR(param)}. Proves {@code preAnalyzeExternalSources} still folds
     * after the class-dispatch change in {@code tryFoldCall}.
     */
    public void testPreAnalyzeExternalSourcesForwardsFoldedYearHints() {
        String path = "s3://bucket/data/*.parquet";
        long ts = Instant.parse("2026-07-13T00:00:00Z").toEpochMilli();
        UnresolvedFunction year = new UnresolvedFunction(EMPTY, "YEAR", List.of(new Literal(EMPTY, ts, DataType.DATETIME)));
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), Map.of());
        LogicalPlan plan = new Filter(EMPTY, relation, new Equals(EMPTY, new UnresolvedAttribute(EMPTY, "year"), year));

        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> hints = captureFilterHints(plan, path);
        assertNotNull(hints);
        List<PartitionFilterHintExtractor.PartitionFilterHint> pathHints = hints.get(path);
        assertNotNull(pathHints);
        assertEquals(1, pathHints.size());
        assertEquals("year", pathHints.get(0).columnName());
        assertEquals(PartitionFilterHintExtractor.Operator.EQUALS, pathHints.get(0).operator());
        assertEquals(List.of(2026L), pathHints.get(0).values());
        assertTrue(
            "session plan stays unresolved",
            plan.anyMatch(n -> n instanceof Filter f && f.condition().anyMatch(UnresolvedFunction.class::isInstance))
        );
    }

    /**
     * Wiring test: a zero {@code LIMIT} over an external relation forwards that relation's path as reading no
     * rows, which is what lets the resolver stop listing once it has a schema.
     */
    public void testPreAnalyzeExternalSourcesForwardsPathReadingNoRows() {
        String path = "s3://bucket/data/*.parquet";
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), Map.of());
        LogicalPlan plan = new Limit(EMPTY, new Literal(EMPTY, 0, DataType.INTEGER), relation);

        CapturedExternalResolve captured = captureExternalResolve(plan, path);
        assertEquals(Set.of(new ExternalSourceSpec(path, Map.of())), captured.specsReadingNoRows());
        assertTrue("a path reading no rows cannot also require eager stats", captured.specsRequiringStats().isEmpty());
    }

    /**
     * Wiring test: a query that reads rows forwards an empty set, so every path resolves against the whole glob
     * exactly as it did before the bound existed.
     */
    public void testPreAnalyzeExternalSourcesForwardsNoPathsReadingNoRowsForPositiveLimit() {
        String path = "s3://bucket/data/*.parquet";
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), Map.of());
        LogicalPlan plan = new Limit(EMPTY, new Literal(EMPTY, 10, DataType.INTEGER), relation);

        CapturedExternalResolve captured = captureExternalResolve(plan, path);
        assertNotNull("wiring must forward a non-null set", captured.specsReadingNoRows());
        assertTrue("a query that reads rows bounds nothing", captured.specsReadingNoRows().isEmpty());
    }

    /**
     * A read whose {@code partition_spec} binds {@code @timestamp} earns the request's own time bounds as listing
     * hints with no {@code WHERE} in the query at all — the Kibana time-picker shape. The per-spec loop calls
     * {@link PartitionSpec#withTimestampBounds} even when {@code PartitionFilterHintExtractor} found nothing for
     * this path: the bounds come from the spec's own {@code partition_spec} and the request filter, not from the
     * hints, so skipping the call on a null hint list loses both the {@code year} IN and the folder range.
     */
    public void testPreAnalyzeExternalSourcesAppliesTimestampBoundsWithNoQueryFilter() {
        String path = "s3://bucket/logs/**";
        UnresolvedExternalRelation relation = new UnresolvedExternalRelation(
            EMPTY,
            Literal.keyword(EMPTY, path),
            Map.of(PartitionSpec.CONFIG_PARTITION_SPEC, "year(@timestamp)")
        );

        CapturedExternalResolve captured = captureExternalResolve(
            relation,
            path,
            new QueryDslTimestampBoundsExtractor.TimestampBounds(
                Instant.parse("2026-02-01T00:00:00Z"),
                Instant.parse("2026-03-01T00:00:00Z")
            )
        );

        ExternalSourceSpec spec = captured.specs().get(0);
        assertNotNull("bounds alone must produce listing hints", captured.filterHints());
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = captured.filterHints().get(spec);
        assertNotNull("the read must carry the projected hints", hints);
        assertThat(hints.stream().map(PartitionFilterHintExtractor.PartitionFilterHint::columnName).toList(), equalTo(List.of("year")));
        assertEquals(PartitionFilterHintExtractor.Operator.IN, hints.get(0).operator());
        // Integer, not Long: the bounds path reads the year off the Instant, where the DATE_EXTRACT fold above
        // carries the folded expression's own LONG.
        assertEquals(List.of(2026), hints.get(0).values());

        assertNotNull("bounds alone must produce a folder range", captured.folderRanges());
        assertNotNull("the spec must carry the folder range", captured.folderRanges().get(spec));
    }

    /**
     * The demand sets are per spec too. Two datasets over one resource, one read under {@code LIMIT 0} and one
     * reading rows: the first owes a schema and nothing else, and the second must not drag it into reading rows.
     * Keyed by resource, the subtraction removes the shared path for both and the {@code LIMIT 0} spec is resolved
     * as a reading query — over-eager at best, and at worst running a declared-mapping check it would have skipped.
     */
    public void testTwoSpecsOverOnePathKeepTheirOwnReadDemand() {
        String path = "s3://bucket/logs/**";
        Map<String, Object> asCsv = Map.of("format", "csv");
        Map<String, Object> asTsv = Map.of("format", "tsv");
        UnresolvedExternalRelation bounded = new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), asCsv);
        UnresolvedExternalRelation reading = new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), asTsv);
        LogicalPlan plan = new UnionAll(
            EMPTY,
            List.of(new Limit(EMPTY, new Literal(EMPTY, 0, DataType.INTEGER), bounded), reading),
            List.of()
        );

        CapturedExternalResolve captured = captureExternalResolve(plan, path);

        assertThat(captured.specs(), hasSize(2));
        assertEquals(
            "only the spec under LIMIT 0 reads no rows",
            Set.of(new ExternalSourceSpec(path, asCsv)),
            captured.specsReadingNoRows()
        );
    }

    /**
     * The eager-stats half of the same separation, which the no-rows test above does not reach. One spec under an
     * ungrouped aggregate and one under a positive {@code LIMIT}, over one resource: only the aggregating spec
     * owes all-file statistics. Forget the configuration when building the key here and every dataset-backed spec
     * falls out of the set, because a dataset's config is never empty — the planning-time statistics path would go
     * silently unused.
     */
    public void testTwoSpecsOverOnePathKeepTheirOwnStatsDemand() {
        String path = "s3://bucket/logs/**";
        Map<String, Object> asCsv = Map.of("format", "csv");
        Map<String, Object> asTsv = Map.of("format", "tsv");
        UnresolvedExternalRelation aggregating = new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), asCsv);
        UnresolvedExternalRelation limited = new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), asTsv);
        LogicalPlan plan = new UnionAll(
            EMPTY,
            List.of(
                new Aggregate(EMPTY, aggregating, List.of(), List.of()),
                new Limit(EMPTY, new Literal(EMPTY, 10, DataType.INTEGER), limited)
            ),
            List.of()
        );

        CapturedExternalResolve captured = captureExternalResolve(plan, path);

        assertThat(captured.specs(), hasSize(2));
        assertEquals(
            "only the aggregating spec owes all-file statistics",
            Set.of(new ExternalSourceSpec(path, asCsv)),
            captured.specsRequiringStats()
        );
        assertEquals(
            "only the aggregating spec owes an unbounded listing",
            Set.of(new ExternalSourceSpec(path, asCsv)),
            captured.specsRequiringUnboundedListing()
        );
    }

    public void testUnservableUngroupedAggregateRequestsUnboundedListingWithoutEagerStats() {
        String path = "s3://bucket/logs/*/*.parquet";
        LogicalPlan plan = new Aggregate(
            EMPTY,
            new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), Map.of()),
            List.of(),
            List.of(new Alias(EMPTY, "s", new UnresolvedFunction(EMPTY, "SUM", List.of(new UnresolvedAttribute(EMPTY, "value")))))
        );

        CapturedExternalResolve captured = captureExternalResolve(plan, path);
        assertTrue("SUM must defer eager stats", captured.specsRequiringStats().isEmpty());
        assertEquals(
            "SUM must keep unbounded listing warming",
            Set.of(new ExternalSourceSpec(path, Map.of())),
            captured.specsRequiringUnboundedListing()
        );
    }

    public void testPreAnalyzeExternalSourcesForwardsExternalPagedReducers() {
        String path = "s3://bucket/logs/*/*.csv";
        LogicalPlan plan = new Aggregate(
            EMPTY,
            new UnresolvedExternalRelation(EMPTY, Literal.keyword(EMPTY, path), Map.of()),
            List.of(),
            List.of()
        );

        assertTrue("default configuration enables external_paged_reducers", captureExternalResolve(plan, path).externalPagedReducers());

        QueryPragmas eagerPragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), false).build());
        Configuration eagerCfg = EsqlTestUtils.configuration(eagerPragmas, "", TEST_PARSER.createStatement("FROM test"));
        assertFalse(
            "preAnalyzeExternalSources must forward pragmas().externalPagedReducers()=false",
            captureExternalResolve(plan, path, null, eagerCfg).externalPagedReducers()
        );
    }

    /**
     * The pruning inputs are per spec, not per resource. Two datasets over one path whose {@code partition_spec}
     * binds a different column each get the hints and folder range their own spec earns: one binds
     * {@code @timestamp} and takes the request's bounds, the other binds {@code ts} and takes nothing. Keyed by the
     * resource, whichever spec the loop reached last would decide for both — listing the bound one's whole glob, or
     * pruning the unbound one's folders against a column it does not partition by.
     * <p>
     * Both relation orders, because the map this replaces kept the last write and an order-dependent gate passes
     * in whichever order happens to be written.
     */
    public void testTwoSpecsOverOnePathEachGetTheirOwnPruningInputs() {
        String path = "s3://bucket/logs/**";
        Map<String, Object> bound = Map.of(PartitionSpec.CONFIG_PARTITION_SPEC, "year(@timestamp)");
        Map<String, Object> unbound = Map.of(PartitionSpec.CONFIG_PARTITION_SPEC, "year(ts)");
        QueryDslTimestampBoundsExtractor.TimestampBounds bounds = new QueryDslTimestampBoundsExtractor.TimestampBounds(
            Instant.parse("2026-02-01T00:00:00Z"),
            Instant.parse("2026-03-01T00:00:00Z")
        );

        for (boolean boundFirst : List.of(true, false)) {
            CapturedExternalResolve captured = captureExternalResolve(
                boundFirst ? twoRelationsOnOnePath(path, bound, unbound) : twoRelationsOnOnePath(path, unbound, bound),
                path,
                bounds
            );

            assertThat("both specs must survive to the resolver", captured.specs(), hasSize(2));
            ExternalSourceSpec boundSpec = new ExternalSourceSpec(path, bound);
            ExternalSourceSpec unboundSpec = new ExternalSourceSpec(path, unbound);
            assertThat(captured.specs(), containsInAnyOrder(boundSpec, unboundSpec));

            List<PartitionFilterHintExtractor.PartitionFilterHint> boundHints = captured.filterHints().get(boundSpec);
            assertNotNull("the @timestamp-bound spec earns the request's bounds", boundHints);
            assertThat(
                boundHints.stream().map(PartitionFilterHintExtractor.PartitionFilterHint::columnName).toList(),
                equalTo(List.of("year"))
            );
            assertEquals(List.of(2026), boundHints.get(0).values());
            assertNotNull("and its folder range", captured.folderRanges().get(boundSpec));

            assertNull("the spec binding another column earns no hints", captured.filterHints().get(unboundSpec));
            assertNull("and no folder range", captured.folderRanges().get(unboundSpec));
        }
    }

    /**
     * Drives {@code EsqlSession#preAnalyzeExternalSources} with a capturing {@link ExternalSourceResolver}
     * and returns the {@code specsRequiringStats} argument it forwarded to {@code resolve(...)}.
     */
    private static Set<ExternalSourceSpec> captureSpecsRequiringStats(LogicalPlan plan, String path) {
        return captureExternalResolve(plan, path).specsRequiringStats();
    }

    /**
     * The forwarded hints, re-keyed by resource. Hints reach the resolver per spec, and these plans hold one spec of
     * each resource, so the two keyings carry the same information here; a plan with two specs over one resource would
     * collide, and this throws rather than drop one.
     */
    private static Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> captureFilterHints(LogicalPlan plan, String path) {
        Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> bySpec = captureExternalResolve(plan, path)
            .filterHints();
        if (bySpec == null) {
            return null;
        }
        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> byPath = new HashMap<>();
        bySpec.forEach((spec, hints) -> {
            assertNull("two specs over [" + spec.path() + "]; assert on the spec-keyed map instead", byPath.put(spec.path(), hints));
        });
        return byPath;
    }

    private record CapturedExternalResolve(
        List<ExternalSourceSpec> specs,
        Set<ExternalSourceSpec> specsRequiringStats,
        Set<ExternalSourceSpec> specsRequiringUnboundedListing,
        Set<ExternalSourceSpec> specsReadingNoRows,
        Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints,
        Map<ExternalSourceSpec, FolderRangePredicate> folderRanges,
        boolean externalPagedReducers
    ) {}

    private static CapturedExternalResolve captureExternalResolve(LogicalPlan plan, String path) {
        return captureExternalResolve(plan, path, null, TEST_CFG);
    }

    private static CapturedExternalResolve captureExternalResolve(
        LogicalPlan plan,
        String path,
        @Nullable QueryDslTimestampBoundsExtractor.TimestampBounds listingBounds
    ) {
        return captureExternalResolve(plan, path, listingBounds, TEST_CFG);
    }

    private static CapturedExternalResolve captureExternalResolve(
        LogicalPlan plan,
        String path,
        @Nullable QueryDslTimestampBoundsExtractor.TimestampBounds listingBounds,
        Configuration configuration
    ) {
        AtomicReference<List<ExternalSourceSpec>> capturedSpecs = new AtomicReference<>();
        AtomicReference<Set<ExternalSourceSpec>> capturedStats = new AtomicReference<>();
        AtomicReference<Set<ExternalSourceSpec>> capturedUnboundedListing = new AtomicReference<>();
        AtomicReference<Set<ExternalSourceSpec>> capturedNoRows = new AtomicReference<>();
        AtomicReference<Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>>> capturedHints =
            new AtomicReference<>();
        AtomicReference<Map<ExternalSourceSpec, FolderRangePredicate>> capturedFolderRanges = new AtomicReference<>();
        AtomicBoolean capturedPagedReducers = new AtomicBoolean();
        AtomicBoolean resolveCalled = new AtomicBoolean();
        // Override the canonical 9-arg resolve entry point so session resolution cannot bypass this fake.
        ExternalSourceResolver capturingResolver = new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, null) {
            @Override
            public void resolve(
                List<ExternalSourceSpec> specs,
                Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints,
                Map<String, DatasetMapping> declaredMappings,
                Set<ExternalSourceSpec> specsRequiringStats,
                Set<ExternalSourceSpec> specsRequiringUnboundedListing,
                Set<ExternalSourceSpec> specsReadingNoRows,
                Map<ExternalSourceSpec, FolderRangePredicate> folderRanges,
                boolean externalPagedReducers,
                ActionListener<ExternalSourceResolution> listener
            ) {
                resolveCalled.set(true);
                capturedSpecs.set(specs);
                capturedStats.set(specsRequiringStats);
                capturedUnboundedListing.set(specsRequiringUnboundedListing);
                capturedNoRows.set(specsReadingNoRows);
                capturedHints.set(filterHints);
                capturedFolderRanges.set(folderRanges);
                capturedPagedReducers.set(externalPagedReducers);
                listener.onResponse(ExternalSourceResolution.EMPTY);
            }
        };

        PreAnalyzer.PreAnalysis preAnalysis = new PreAnalyzer.PreAnalysis(
            Map.of(),
            List.of(),
            List.of(),
            Set.of(),
            false,
            false,
            false,
            false,
            false,
            false,
            false,
            List.of(path),
            List.of(),
            Set.of()
        );
        EsqlSession.PreAnalysisResult result = new EsqlSession.PreAnalysisResult(Set.of(), Set.of());
        PlainActionFuture<EsqlSession.PreAnalysisResult> future = new PlainActionFuture<>();
        EsqlSession.preAnalyzeExternalSources(
            capturingResolver,
            plan,
            preAnalysis,
            result,
            future,
            configuration,
            new EsqlFunctionRegistry(),
            listingBounds
        );
        future.actionGet();
        assertTrue("resolve must be invoked when externalSourcePaths is non-empty", resolveCalled.get());
        // The specs come from the plan's relations, not from preAnalysis.externalSourcePaths(). Every relation in
        // these plans reads `path`, and a plan may hold more than one of them reading it differently, so the
        // assertion is that the session forwards that resource and nothing else — not how many specs it forwards.
        assertThat(
            "the session must forward the plan's own specs",
            capturedSpecs.get().stream().map(ExternalSourceSpec::path).distinct().toList(),
            equalTo(List.of(path))
        );
        return new CapturedExternalResolve(
            capturedSpecs.get(),
            capturedStats.get(),
            capturedUnboundedListing.get(),
            capturedNoRows.get(),
            capturedHints.get(),
            capturedFolderRanges.get(),
            capturedPagedReducers.get()
        );
    }

    /**
     * A later analysis replaces the names of the patterns it resolved again, and keeps those of the others.
     */
    public void testALaterAnalysisKeepsTheGrantedNamesOfOtherPatterns() {
        GrantedNames before = new GrantedNames(Map.of("", List.of()), false);
        GrantedNames after = new GrantedNames(Map.of("", List.of()), true);
        Map<String, GrantedNames> first = EsqlSession.withGrantedNames(
            Map.of(),
            List.of(resolvedIndex("again").withGrantedNames(before), resolvedIndex("once").withGrantedNames(before)),
            List.of()
        );
        Map<String, GrantedNames> second = EsqlSession.withGrantedNames(
            first,
            List.of(resolvedIndex("again").withGrantedNames(after), IndexResolution.invalid("the filter left no index")),
            List.of()
        );
        assertThat(second, equalTo(Map.of("again", after, "once", before)));
    }

    private static IndexResolution resolvedIndex(String indexName) {
        return IndexResolution.valid(
            new EsIndex(indexName, Map.of(), Map.of(indexName, new IndexProperties(IndexMode.STANDARD, 0)), Map.of(), Map.of()),
            Set.of(indexName),
            Map.of()
        );
    }

    public void testSuppliedSettingNamesCountsBothSurfaces() {
        // A setting supplied via the request body and a different one via in-query SET are both counted.
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(null);
        request.set(QuerySettings.TIME_ZONE, ZoneOffset.UTC);
        QuerySetting projectRouting = new QuerySetting(EMPTY, new Alias(EMPTY, "project_routing", Literal.keyword(EMPTY, "p")));
        EsqlStatement statement = new EsqlStatement(null, List.of(projectRouting));
        assertThat(EsqlSession.suppliedSettingNames(request, statement), equalTo(Set.of("time_zone", "project_routing")));
    }

    public void testNullRequestFilterLeavesEqlSourcesUntouched() {
        LogicalPlan plan = new Limit(EMPTY, Literal.integer(EMPTY, 10), eqlRelation());
        assertThat(EsqlSession.applyRequestFilterToEqlSources(plan, null, TransportVersion.current()), sameInstance(plan));
    }

    public void testRequestFilterReachesEqlSourceBelowAParent() {
        QueryBuilder filter = QueryBuilders.rangeQuery("@timestamp").gte("now-15m");
        LogicalPlan plan = analyzed(new Limit(EMPTY, Literal.integer(EMPTY, 10), eqlRelation()));
        LogicalPlan stamped = EsqlSession.applyRequestFilterToEqlSources(plan, filter, TransportVersion.current());
        EqlRelation eql = (EqlRelation) ((Limit) stamped).child();
        assertThat(eql.requestFilter(), sameInstance(filter));
        assertTrue(stamped.analyzed());
    }

    public void testEqlSourceInsideViewIsLeftToTheViewOutputFilter() {
        QueryBuilder filter = QueryBuilders.termQuery("host", "a");
        EqlRelation outsideView = eqlRelation();
        EqlRelation insideView = eqlRelation();
        LogicalPlan stamped = EsqlSession.applyRequestFilterToEqlSources(
            analyzed(viewNextToBareBranch(outsideView, insideView)),
            filter,
            TransportVersion.current()
        );
        BranchPlan branches = (BranchPlan) stamped;
        assertThat(((EqlRelation) branches.namedSubqueries().get(null)).requestFilter(), sameInstance(filter));
        assertThat(branches.namedSubqueries().get("eql_view"), sameInstance(insideView));
        assertTrue(stamped.analyzed());
    }

    public void testEqlSourceInsideViewIsFilteredWhenTheViewOutputRewriteCannotRun() {
        TransportVersion tooOld = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_request_filter_on_dataset"));
        assertFalse(ViewRequestFilterRewriter.supportsRewrite(tooOld));
        QueryBuilder filter = QueryBuilders.termQuery("host", "a");
        LogicalPlan stamped = EsqlSession.applyRequestFilterToEqlSources(
            analyzed(viewNextToBareBranch(eqlRelation(), eqlRelation())),
            filter,
            tooOld
        );
        stamped.forEachDown(LogicalPlan.class, p -> assertTrue(p.analyzed()));
        List<LogicalPlan> eqlSources = stamped.collect(EqlRelation.class::isInstance);
        assertThat(eqlSources, hasSize(2));
        for (LogicalPlan eql : eqlSources) {
            assertThat(((EqlRelation) eql).requestFilter(), sameInstance(filter));
        }
    }

    public void testScopeEqlIndexPatternsUnderARequestFilterOrATimeRangeOnTheirPattern() {
        UnresolvedRelation from = new UnresolvedRelation(
            EMPTY,
            new IndexPattern(EMPTY, "logs-*"),
            false,
            List.of(),
            IndexMode.STANDARD,
            null
        );
        UnresolvedEqlRelation eql = new UnresolvedEqlRelation(
            EMPTY,
            new IndexPattern(EMPTY, "logs-*"),
            "process where true",
            Map.of(),
            EqlRelation.Mode.EVENT,
            false,
            List.of()
        );
        LinkedHashMap<String, LogicalPlan> children = new LinkedHashMap<>();
        children.put("from", from);
        children.put("eql", eql);
        LogicalPlan plan = new BranchPlan(EMPTY, children, Map.of(), List.of());

        assertThat(EsqlSession.scopeEqlIndexPatterns(plan, null, Set.of()), sameInstance(plan));
        assertThat(EsqlSession.scopeEqlIndexPatterns(plan, null, Set.of(new IndexPattern(EMPTY, "metrics-*"))), sameInstance(plan));

        assertEqlScopedApartFrom(from, EsqlSession.scopeEqlIndexPatterns(plan, QueryBuilders.termQuery("host", "a"), Set.of()));
        assertEqlScopedApartFrom(from, EsqlSession.scopeEqlIndexPatterns(plan, null, Set.of(from.indexPattern())));
    }

    private static void assertEqlScopedApartFrom(UnresolvedRelation from, LogicalPlan scoped) {
        BranchPlan branches = (BranchPlan) scoped;
        IndexPattern eqlPattern = ((UnresolvedEqlRelation) branches.namedSubqueries().get("eql")).indexPattern();
        assertTrue(eqlPattern.isEqlSource());
        assertThat(eqlPattern.indexPattern(), equalTo("logs-*"));
        assertThat(eqlPattern, not(equalTo(from.indexPattern())));
        assertThat(branches.namedSubqueries().get("from"), sameInstance(from));
    }

    public void testEqlPatternConflictsWithATimeSeriesSourceOnItsPatternEvenUnderARequestFilterOrATimeRange() {
        LogicalPlan plan = TEST_PARSER.parseQuery(
            randomFrom("FROM (TS p), (EQL p \"any where true\")", "FROM (EQL p \"any where true\"), (TS p)")
        );
        assertTimeSeriesConflict(plan);

        IndexPattern timeSeries = plan.collect(UnresolvedRelation.class).get(0).indexPattern();
        LogicalPlan underRequestFilter = EsqlSession.scopeEqlIndexPatterns(plan, QueryBuilders.termQuery("host", "a"), Set.of());
        LogicalPlan underTimeRange = EsqlSession.scopeEqlIndexPatterns(plan, null, Set.of(timeSeries));
        for (LogicalPlan scoped : List.of(underRequestFilter, underTimeRange)) {
            assertTrue(scoped.collect(UnresolvedEqlRelation.class).get(0).indexPattern().isEqlSource());
            assertTimeSeriesConflict(scoped);
        }
    }

    private static void assertTimeSeriesConflict(LogicalPlan plan) {
        expectThrows(
            IllegalStateException.class,
            containsString("index pattern 'p' found with different index mode"),
            () -> new PreAnalyzer().preAnalyze(plan)
        );
    }

    public void testFieldCapsFilterSkipsEqlAndViewInternalPatterns() {
        QueryBuilder filter = QueryBuilders.termQuery("host", "a");
        IndexPattern from = new IndexPattern(EMPTY, "logs-*");
        IndexPattern viewInternal = new IndexPattern(EMPTY, "views-*");
        assertThat(EsqlSession.fieldCapsFilter(from, Set.of(viewInternal), filter), sameInstance(filter));
        assertNull(EsqlSession.fieldCapsFilter(from.forEqlSource(), Set.of(viewInternal), filter));
        assertNull(EsqlSession.fieldCapsFilter(viewInternal, Set.of(viewInternal), filter));
        assertNull(EsqlSession.fieldCapsFilter(from, Set.of(), null));
    }

    private static EqlRelation eqlRelation() {
        return new EqlRelation(
            EMPTY,
            new IndexPattern(EMPTY, "logs-*"),
            "process where true",
            Map.of(),
            EqlRelation.Mode.EVENT,
            false,
            List.of(new ReferenceAttribute(EMPTY, "host", DataType.KEYWORD))
        );
    }

    private static LogicalPlan analyzed(LogicalPlan plan) {
        plan.forEachDown(LogicalPlan.class, LogicalPlan::setAnalyzed);
        return plan;
    }

    private static BranchPlan viewNextToBareBranch(EqlRelation bare, EqlRelation insideView) {
        LinkedHashMap<String, LogicalPlan> children = new LinkedHashMap<>();
        children.put(null, bare);
        children.put("eql_view", insideView);
        return new BranchPlan(EMPTY, children, Map.of("eql_view", BranchIdentity.view("eql_view")), bare.output());
    }

    /**
     * What a warm serve would compose for {@code key}: the schema record's own file facts with the
     * measurements committed under that record's read layered over them.
     * <p>
     * The two kinds of fact are separate stores, so a measurement is no longer read off the schema record.
     * These cases assert on what is served, which is the composition, so composing here the way
     * {@code ExternalSourceResolver#buildMetadataFromCache} does keeps them testing the served answer rather
     * than the storage layout.
     */
    private static Map<String, Object> servedMetadata(ExternalSourceCacheService cache, SchemaCacheKey key, SchemaCacheEntry record) {
        String stamp = record.safeMetadata().get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY) instanceof String str && str.isEmpty() == false
            ? str
            : null;
        Map<String, Object> statistics = cache.getStatistics(StatisticsKey.of(key, stamp));
        if (statistics == null || statistics.isEmpty()) {
            return record.safeMetadata();
        }
        Map<String, Object> composed = new HashMap<>(record.safeMetadata());
        composed.putAll(statistics);
        return composed;
    }

    /** A refusal for a closed dataset flags the query as an external-source one, so its failure is metered, and still fails it. */
    public void testClosedDatasetRefusalFlagsTheQueryAsExternalSource() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        AtomicReference<Exception> failure = new AtomicReference<>();
        ActionListener<String> listener = EsqlSession.recordClosedRefusal(
            ActionListener.wrap(r -> fail("no response expected"), failure::set),
            PROJECT,
            executionInfo
        );

        Exception refusal = new DatasetClosedException("sales");
        listener.onFailure(refusal);

        assertTrue(executionInfo.externalSource());
        // only the refused dataset, not the others in the project
        assertThat(executionInfo.datasets(), contains("sales"));
        assertThat(executionInfo.dataSources(), contains("s3_main"));
        assertThat(failure.get(), sameInstance(refusal));
    }

    public void testOtherFailuresAreNotFlaggedAsExternalSource() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        AtomicReference<Exception> failure = new AtomicReference<>();
        ActionListener<String> listener = EsqlSession.recordClosedRefusal(
            ActionListener.wrap(r -> fail("no response expected"), failure::set),
            ProjectMetadata.builder(ProjectId.DEFAULT).build(),
            executionInfo
        );

        Exception other = new IllegalStateException("boom");
        listener.onFailure(other);

        assertFalse(executionInfo.externalSource());
        assertThat(executionInfo.datasets(), empty());
        assertThat(failure.get(), sameInstance(other));
    }

    /** A response handler that throws must not complete the listener a second time, with a failure. */
    public void testAThrowingResponseHandlerDoesNotCompleteTheListenerTwice() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        AtomicInteger failures = new AtomicInteger();
        ActionListener<String> throwing = new ActionListener<>() {
            @Override
            public void onResponse(String response) {
                throw new IllegalStateException("response handler failed");
            }

            @Override
            public void onFailure(Exception e) {
                failures.incrementAndGet();
            }
        };

        ActionListener<String> listener = EsqlSession.recordClosedRefusal(
            throwing,
            ProjectMetadata.builder(ProjectId.DEFAULT).build(),
            executionInfo
        );

        expectThrows(IllegalStateException.class, () -> listener.onResponse("ok"));
        assertThat(failures.get(), equalTo(0));
    }

    // -- maxIndexedValues: how long a terms query the indices an IN subquery reads accept --

    public void testMaxIndexedValuesIsTheSmallestMaxTermsCountOfTheLocalIndices() {
        ProjectMetadata metadata = projectWithMaxTermsCount(Map.of("wide", 5_000, "narrow", 150, "middle", 1_000));
        EsRelation relation = relationOver(Map.of("", List.of("wide", "narrow", "middle")));

        assertThat(EsqlSession.maxIndexedValues(relation, metadata, true), equalTo(150));
    }

    public void testMaxIndexedValuesUsesTheDefaultMaxTermsCount() {
        int defaultMaxTermsCount = IndexSettings.MAX_TERMS_COUNT_SETTING.getDefault(Settings.EMPTY);
        ProjectMetadata metadata = projectWithMaxTermsCount(Map.of("idx", defaultMaxTermsCount));
        Settings noSetting = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build();
        metadata = ProjectMetadata.builder(metadata)
            .put(IndexMetadata.builder("unset").settings(noSetting).numberOfShards(1).numberOfReplicas(0))
            .build();

        assertThat(EsqlSession.maxIndexedValues(relationOver(Map.of("", List.of("unset"))), metadata, true), equalTo(defaultMaxTermsCount));
    }

    /**
     * A remote cluster's limit is not known here, and one lower than the list makes its shards fail the query, so any remote index
     * leaves the limit unknown, whatever the local indices say and in whatever order the clusters come.
     */
    public void testMaxIndexedValuesIsUnknownWhenAnIndexIsOnARemoteCluster() {
        ProjectMetadata metadata = projectWithMaxTermsCount(Map.of("idx", 5_000));

        assertThat(EsqlSession.maxIndexedValues(relationOver(Map.of("cluster-a", List.of("idx"))), metadata, true), equalTo(0));

        Map<String, List<String>> localFirst = new LinkedHashMap<>();
        localFirst.put("", List.of("idx"));
        localFirst.put("cluster-a", List.of("idx"));
        assertThat(EsqlSession.maxIndexedValues(relationOver(localFirst), metadata, true), equalTo(0));

        Map<String, List<String>> remoteFirst = new LinkedHashMap<>();
        remoteFirst.put("cluster-a", List.of("idx"));
        remoteFirst.put("", List.of("idx"));
        assertThat(EsqlSession.maxIndexedValues(relationOver(remoteFirst), metadata, true), equalTo(0));
    }

    public void testMaxIndexedValuesIsUnknownWhenTheMetadataHasNoSuchIndex() {
        ProjectMetadata metadata = projectWithMaxTermsCount(Map.of("idx", 5_000));

        assertThat(EsqlSession.maxIndexedValues(relationOver(Map.of("", List.of("idx", "gone"))), metadata, true), equalTo(0));
    }

    public void testMaxIndexedValuesIsUnknownWithoutMetadataOrIndices() {
        assertThat(EsqlSession.maxIndexedValues(relationOver(Map.of("", List.of("idx"))), null, true), equalTo(0));
        assertThat(EsqlSession.maxIndexedValues(relationOver(Map.of()), projectWithMaxTermsCount(Map.of("idx", 5_000)), true), equalTo(0));
    }

    /**
     * A field that keeps only doc values cannot be queried by a {@code terms} query when expensive queries are not allowed, and the
     * planner cannot see which fields those are, so the limit is capped at the default. A lower known limit still applies.
     */
    public void testMaxIndexedValuesIsCappedAtTheDefaultWhenExpensiveQueriesAreNotAllowed() {
        int defaultLimit = AbstractInSubqueryJoin.DEFAULT_FILTER_PATH_MAX_VALUES;
        ProjectMetadata metadata = projectWithMaxTermsCount(Map.of("wide", 5_000, "narrow", 50));
        EsRelation wide = relationOver(Map.of("", List.of("wide")));
        EsRelation narrow = relationOver(Map.of("", List.of("narrow")));

        assertThat(EsqlSession.maxIndexedValues(wide, metadata, true), equalTo(5_000));
        assertThat(EsqlSession.maxIndexedValues(wide, metadata, false), equalTo(defaultLimit));
        assertThat(EsqlSession.maxIndexedValues(narrow, metadata, false), equalTo(50));
        assertThat(EsqlSession.maxIndexedValues(relationOver(Map.of("cluster-a", List.of("wide"))), metadata, false), equalTo(0));
    }

    private static ProjectMetadata projectWithMaxTermsCount(Map<String, Integer> maxTermsCountByIndex) {
        ProjectMetadata.Builder project = ProjectMetadata.builder(ProjectId.DEFAULT);
        maxTermsCountByIndex.forEach((index, maxTermsCount) -> {
            Settings settings = Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                .put(IndexSettings.MAX_TERMS_COUNT_SETTING.getKey(), maxTermsCount)
                .build();
            project.put(IndexMetadata.builder(index).settings(settings).numberOfShards(1).numberOfReplicas(0));
        });
        return project.build();
    }

    private static EsRelation relationOver(Map<String, List<String>> concreteIndices) {
        return new EsRelation(Source.EMPTY, "idx", IndexMode.STANDARD, Map.of(), concreteIndices, Map.of(), List.of());
    }

    private static UnresolvedExternalRelation relation(String datasetName) {
        return new UnresolvedExternalRelation(
            Source.EMPTY,
            Literal.keyword(Source.EMPTY, "s3://bucket/data.parquet"),
            Map.of(),
            List.of(),
            datasetName
        );
    }

    /** Each dataset the plan resolved is recorded once, with its data source, and a relation from no dataset is not. */
    public void testDatasetsAndTheirDataSourcesAreRecorded() {
        LogicalPlan plan = new UnionAll(
            Source.EMPTY,
            List.of(relation("sales"), relation("clicks"), relation("returns"), relation("sales"), relation(null)),
            List.of()
        );
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);

        EsqlSession.recordDatasetNames(plan, PROJECT, executionInfo);

        assertThat(executionInfo.datasets(), containsInAnyOrder("sales", "returns", "clicks"));
        assertThat(executionInfo.dataSources(), containsInAnyOrder("s3_main", "gcs_web"));
    }

    public void testOversizedCopiedResultIdentifiesTheJoin() {
        var factory = TestBlockFactory.getNonBreakingInstance();
        var origin = new Source(2, 2, "INNER JOIN (FROM other | KEEP id) ON id");
        var limit = new SubPlanResultLimit(ByteSizeValue.ofKb(1), origin);
        try (
            Page first = new Page(factory.newConstantIntBlockWith(1, 1000));
            Page second = new Page(factory.newConstantIntBlockWith(2, 1000))
        ) {
            assertTrue(first.ramBytesUsedByBlocks() + second.ramBytesUsedByBlocks() < limit.maxSize().getBytes());
            var result = new Result(
                List.of(getFieldAttribute("id", DataType.INTEGER)),
                List.of(first, second),
                null,
                TEST_CFG,
                DriverCompletionInfo.EMPTY,
                null,
                null
            );
            var e = expectThrows(
                IllegalArgumentException.class,
                () -> EsqlSession.resultToPlan(new Source(2, 27, "KEEP id"), result, factory, limit, true)
            );
            assertThat(
                e.getMessage(),
                startsWith(
                    "line 2:3: The intermediate results for [INNER JOIN (FROM other | KEEP id) ON id] do not fit in memory. They require ["
                )
            );
            assertThat(e.getMessage(), containsString("[esql.intermediate_local_relation_max_size] limits them to [1kb]"));
        }
    }

    /**
     * Two sibling IN subqueries over an aliased {@code Project} execute their dependency-free subplans
     * without running the post-substitution pass, then invoke it exactly once on the completed main plan.
     */
    public void testPostSubstitutionInvokedOnceForTwoSubqueries() throws Exception {
        FieldAttribute id = getFieldAttribute("id", DataType.INTEGER);
        FieldAttribute year = getFieldAttribute("year", DataType.INTEGER);
        FieldAttribute month = getFieldAttribute("month", DataType.INTEGER);
        EsRelation leftSource = new EsRelation(
            EMPTY,
            "ds",
            IndexMode.STANDARD,
            Map.of(),
            Map.of("", List.of("ds")),
            Map.of(),
            List.of(id, year, month)
        );
        Alias yAlias = new Alias(EMPTY, "y", year);
        Alias mAlias = new Alias(EMPTY, "m", month);
        Project aliased = new Project(EMPTY, leftSource, List.of(id, yAlias, mAlias));

        FieldAttribute wantedYear = getFieldAttribute("year", DataType.INTEGER);
        EsRelation yearSubquery = new EsRelation(
            EMPTY,
            "wanted_years",
            IndexMode.STANDARD,
            Map.of(),
            Map.of("", List.of("wanted_years")),
            Map.of(),
            List.of(wantedYear)
        );
        FieldAttribute wantedMonth = getFieldAttribute("month", DataType.INTEGER);
        EsRelation monthSubquery = new EsRelation(
            EMPTY,
            "wanted_months",
            IndexMode.STANDARD,
            Map.of(),
            Map.of("", List.of("wanted_months")),
            Map.of(),
            List.of(wantedMonth)
        );

        SemiJoin first = new SemiJoin(EMPTY, aliased, yearSubquery, List.of(yAlias.toAttribute()), List.of(wantedYear));
        SemiJoin second = new SemiJoin(EMPTY, first, monthSubquery, List.of(mAlias.toAttribute()), List.of(wantedMonth));
        LogicalPlan optimized = new Limit(EMPTY, Literal.integer(EMPTY, 1000), second);
        optimized.forEachUp(LogicalPlan::setOptimized);

        List<LogicalPlan> invokedOn = new ArrayList<>();
        runSubPlansWithCounter(optimized, invokedOn);

        assertThat("two sibling subqueries must invoke postSubstitutionFilterPushdown exactly once", invokedOn, hasSize(1));
        LogicalPlan completed = invokedOn.getFirst();
        assertThat(completed.anyMatch(p -> p instanceof SubPlanHolder || p instanceof StubRelation), is(false));
        completed.forEachDown(node -> assertThat(node.optimized(), is(true)));
        Filter pushed = completed.collect(Filter.class).getFirst();
        assertThat("both substituted filters must combine and push past Project onto EsRelation", pushed.child(), sameInstance(leftSource));
        assertThat(pushed.condition().collect(In.class), hasSize(2));
    }

    /**
     * Plain queries with no subplans and approximation-only queries must never invoke {@code postSubstitutionFilterPushdown()}.
     */
    public void testPostSubstitutionNotInvokedForNoSubstitutionOrApproximationOnly() throws Exception {
        FieldAttribute id = getFieldAttribute("id", DataType.INTEGER);
        EsRelation relation = new EsRelation(
            EMPTY,
            "test",
            IndexMode.STANDARD,
            Map.of(),
            Map.of("", List.of("test")),
            Map.of(),
            List.of(id)
        );
        LogicalPlan plain = new Limit(EMPTY, Literal.integer(EMPTY, 10), relation);
        plain.forEachUp(LogicalPlan::setOptimized);

        List<LogicalPlan> plainInvocations = new ArrayList<>();
        runSubPlansWithCounter(plain, plainInvocations);
        assertThat("no-substitution plan must not invoke postSubstitutionFilterPushdown", plainInvocations, empty());

        Aggregate aggregate = new Aggregate(EMPTY, relation, List.of(), List.of(new Alias(EMPTY, "s", new Sum(EMPTY, id))));
        LogicalPlan approxInput = new Limit(EMPTY, Literal.integer(EMPTY, 1000), aggregate);
        LogicalPlan approxPlan = ApproximationPlan.get(
            approxInput,
            ApproximationVerifier.verifyPlan(approxInput, TransportVersion.current()),
            ApproximationSettings.DEFAULT
        );
        approxPlan.forEachUp(LogicalPlan::setOptimized);

        List<LogicalPlan> approxInvocations = new ArrayList<>();
        Configuration approxCfg = EsqlTestUtils.configuration(
            TEST_CFG.pragmas(),
            "FROM test | STATS s = SUM(id)",
            TEST_PARSER.createStatement("SET approximation = true; FROM test | STATS s = SUM(id)")
        );
        runSubPlansWithCounter(approxPlan, approxCfg, approxInvocations);
        assertThat("approximation-only plan must not invoke postSubstitutionFilterPushdown", approxInvocations, empty());
    }

    private static EsRelation leftSourceWithIdAndYear(FieldAttribute id, FieldAttribute year) {
        return new EsRelation(EMPTY, "ds", IndexMode.STANDARD, Map.of(), Map.of("", List.of("ds")), Map.of(), List.of(id, year));
    }

    private static LogicalPlan nestedInlineJoinPlan(EsRelation leftSource, FieldAttribute id, FieldAttribute year) {
        Alias yAlias = new Alias(EMPTY, "y", year);
        Project aliased = new Project(EMPTY, leftSource, List.of(id, yAlias));
        FieldAttribute wantedYear = getFieldAttribute("year", DataType.INTEGER);
        EsRelation yearSubquery = new EsRelation(
            EMPTY,
            "wanted_years",
            IndexMode.STANDARD,
            Map.of(),
            Map.of("", List.of("wanted_years")),
            Map.of(),
            List.of(wantedYear)
        );
        SemiJoin innerSemi = new SemiJoin(EMPTY, aliased, yearSubquery, List.of(yAlias.toAttribute()), List.of(wantedYear));
        LogicalPlan inlineRight = new Aggregate(
            EMPTY,
            new StubRelation(EMPTY, List.of(id, yAlias.toAttribute())),
            List.of(),
            List.of(new Alias(EMPTY, "c", new Count(EMPTY, id)))
        );
        LogicalPlan optimized = new InlineJoin(EMPTY, innerSemi, inlineRight, JoinTypes.LEFT, List.of(), List.of());
        optimized.forEachUp(LogicalPlan::setOptimized);
        return optimized;
    }

    /**
     * When a nested intermediate phase ({@code InlineJoin} depending on an inner {@code SemiJoin}) becomes
     * runnable, it invokes {@code postSubstitutionFilterPushdown()} once on that holder-free intermediate plan
     * and once on the completed main plan.
     */
    public void testPostSubstitutionInvokedForAffectedNestedIntermediatePlan() throws Exception {
        FieldAttribute id = getFieldAttribute("id", DataType.INTEGER);
        FieldAttribute year = getFieldAttribute("year", DataType.INTEGER);
        EsRelation leftSource = leftSourceWithIdAndYear(id, year);
        LogicalPlan optimized = nestedInlineJoinPlan(leftSource, id, year);

        List<LogicalPlan> invokedOn = new ArrayList<>();
        runSubPlansWithCounter(optimized, invokedOn);

        assertThat("expected 1 invocation on runnable nested intermediate subplan + 1 on completed main plan", invokedOn, hasSize(2));
        for (LogicalPlan plan : invokedOn) {
            assertThat(plan.anyMatch(p -> p instanceof SubPlanHolder || p instanceof StubRelation), is(false));
            plan.forEachDown(node -> assertThat(node.optimized(), is(true)));
            Filter pushed = plan.collect(Filter.class).getFirst();
            assertThat(pushed.child(), sameInstance(leftSource));
        }
    }

    /**
     * Verifies that post-substitution optimization at both the nested intermediate phase and the completed main plan
     * is metered in {@code planningCpuNanos} (including after {@code finish()} and across repeated {@code finish()})
     * and {@link PlanTimeProfile#logicalOptimizationNanos()}, that earlier returned phase profiles do not inherit
     * timing added by later phases, and that driver execution and pass failures behave correctly.
     */
    public void testPostSubstitutionOptimizationMetersPlanningCpuAndProfileTime() throws Exception {
        FieldAttribute id = getFieldAttribute("id", DataType.INTEGER);
        FieldAttribute year = getFieldAttribute("year", DataType.INTEGER);
        LogicalPlan optimized = nestedInlineJoinPlan(leftSourceWithIdAndYear(id, year), id, year);

        // Success path: Site A (nested phase) + Site B (main plan) burn 200 + 300 ns; runner burns 10_000 ns (excluded).
        FakeCpuClock clock = new FakeCpuClock();
        EsqlExecutionInfo successInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        PlanTimeProfile successProfile = new PlanTimeProfile();
        int[] passCpu = { 200, 300 };
        int[] callCount = { 0 };
        Result finalResult = runSubPlans(
            optimized,
            TEST_CFG,
            new PlanningCpuTracker(clock),
            () -> clock.burn(1000L),
            successInfo,
            successProfile,
            (plan, ctx, superCall) -> {
                clock.burn(passCpu[callCount[0]++]);
                // Advance at least 1 ns tick so nested and main phase logicalOptimizationNanos are strictly distinct.
                long t0 = System.nanoTime();
                while (System.nanoTime() == t0) {
                    Thread.onSpinWait();
                }
                return superCall.get();
            },
            () -> clock.burn(10_000L)
        );
        assertEquals(2, callCount[0]);
        assertEquals(1500L, successInfo.queryProfile().planningCpuNanos());
        assertThat(successProfile.logicalOptimizationNanos(), greaterThan(0L));

        // Earlier phase profiles must snapshot timing at capture and never report later phases' logical optimization time.
        List<PlanProfile> phases = finalResult.completionInfo().planProfiles();
        assertThat(phases, hasSize(3));
        assertEquals("semi_join", phases.get(0).phaseKind());
        assertEquals(0L, phases.get(0).planTimeProfile().logicalOptimizationNanos());
        assertEquals("inline_join", phases.get(1).phaseKind());
        long nestedLogicalNanos = phases.get(1).planTimeProfile().logicalOptimizationNanos();
        assertThat(nestedLogicalNanos, greaterThan(0L));
        assertEquals("main", phases.get(2).phaseKind());
        assertThat(phases.get(2).planTimeProfile().logicalOptimizationNanos(), greaterThan(nestedLogicalNanos));
        assertEquals(successProfile.logicalOptimizationNanos(), phases.get(2).planTimeProfile().logicalOptimizationNanos());

        // Failure path: post-substitution throws after burning 175 ns -> CPU and profile timer still recorded.
        FakeCpuClock failClock = new FakeCpuClock();
        EsqlExecutionInfo failInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        PlanTimeProfile failProfile = new PlanTimeProfile();
        RuntimeException thrown = expectThrows(
            RuntimeException.class,
            () -> runSubPlans(
                optimized,
                TEST_CFG,
                new PlanningCpuTracker(failClock),
                () -> failClock.burn(1000L),
                failInfo,
                failProfile,
                (plan, ctx, superCall) -> {
                    failClock.burn(175L);
                    throw new RuntimeException("post-substitution failure");
                },
                () -> failClock.burn(10_000L)
            )
        );
        assertThat(thrown.getMessage(), containsString("post-substitution failure"));
        assertEquals(1175L, failInfo.queryProfile().planningCpuNanos());
        assertThat(failProfile.logicalOptimizationNanos(), greaterThan(0L));
    }

    @FunctionalInterface
    private interface PostSubstitutionHook {
        LogicalPlan apply(LogicalPlan plan, LogicalOptimizerContext ctx, java.util.function.Supplier<LogicalPlan> superCall);
    }

    private void runSubPlansWithCounter(LogicalPlan optimizedPlan, List<LogicalPlan> invokedOn) throws Exception {
        runSubPlansWithCounter(optimizedPlan, TEST_CFG, invokedOn);
    }

    private void runSubPlansWithCounter(LogicalPlan optimizedPlan, Configuration cfg, List<LogicalPlan> invokedOn) throws Exception {
        runSubPlans(
            optimizedPlan,
            cfg,
            null,
            () -> {},
            new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
            new PlanTimeProfile(),
            (plan, ctx, superCall) -> {
                LogicalPlan rewritten = superCall.get();
                invokedOn.add(rewritten);
                return rewritten;
            },
            () -> {}
        );
    }

    private Result runSubPlans(
        LogicalPlan optimizedPlan,
        Configuration cfg,
        @Nullable PlanningCpuTracker testTracker,
        Runnable initialPlanningBurn,
        EsqlExecutionInfo executionInfo,
        PlanTimeProfile planTimeProfile,
        PostSubstitutionHook hook,
        Runnable onRunnerInvoke
    ) throws Exception {
        Set<Setting<?>> settings = new HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        settings.addAll(InferenceSettings.getSettings());
        settings.addAll(PlannerSettings.settings());
        settings.addAll(EsqlFlags.ALL_ESQL_FLAGS_SETTINGS);
        var threadPool = new TestThreadPool(getTestName());
        try {
            ClusterService clusterService = ClusterServiceUtils.createClusterService(
                threadPool,
                new ClusterSettings(Settings.EMPTY, settings)
            );
            try {
                TransportService transportService = mock(TransportService.class);
                doReturn(threadPool).when(transportService).getThreadPool();
                TransportActionServices services = new TransportActionServices(
                    mock(Client.class),
                    transportService,
                    mock(SearchService.class),
                    null,
                    clusterService,
                    mock(ProjectResolver.class),
                    mock(IndexNameExpressionResolver.class),
                    new org.elasticsearch.usage.UsageService(),
                    new InferenceService(mock(Client.class), clusterService),
                    UserAgentParserRegistry.NOOP,
                    IpLocationService.NOOP,
                    new BlockFactoryProvider(PlannerUtils.NON_BREAKING_BLOCK_FACTORY),
                    new PlannerSettings.Holder(clusterService),
                    CrossProjectModeDecider.NOOP,
                    null,
                    null,
                    new QueryScopeRegistry((queryId, queryFactory, memory, onClosing) -> null)
                );
                EsqlSession session = new EsqlSession(
                    "test-session",
                    TransportVersion.current(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    TEST_PARSER,
                    null,
                    TEST_FUNCTION_REGISTRY,
                    PromqlFunctionRegistry.INSTANCE,
                    EsqlTestUtils.TEST_ANALYSIS_REGISTRY,
                    new Mapper(),
                    EsqlTestUtils.TEST_VERIFIER,
                    new Metrics(TEST_FUNCTION_REGISTRY, true, true),
                    new PlanTelemetry(TEST_FUNCTION_REGISTRY, List.of()),
                    (indicesOptions, indexExpressions, returnLocalAll) -> Map.of(),
                    ProjectMetadata.builder(ProjectId.DEFAULT).build(),
                    PlannerSettings.DEFAULTS,
                    services,
                    null
                ) {
                    @Override
                    PlanningCpuTracker planningCpu() {
                        return testTracker != null ? testTracker : super.planningCpu();
                    }

                    @Override
                    LogicalPlan optimizePostSubstitution(LogicalPlan plan, LogicalOptimizerContext ctx) {
                        return hook.apply(plan, ctx, () -> super.optimizePostSubstitution(plan, ctx));
                    }
                };
                LogicalOptimizerContext optCtx = new LogicalOptimizerContext(
                    cfg,
                    FoldContext.small(),
                    TransportVersion.current(),
                    new EsqlFlags(clusterService.getClusterSettings())
                );
                PhysicalPlanOptimizer physicalOptimizer = new PhysicalPlanOptimizer(
                    new PhysicalOptimizerContext(cfg, TransportVersion.current())
                );
                EsqlSession.PlanRunner runner = (role, plan, configuration, foldContext, profile, maxResultSize, listener) -> {
                    onRunnerInvoke.run();
                    List<Attribute> schema = plan.output();
                    List<Page> pages = List.of();
                    if (role == EsqlSession.PlanRunner.Role.INTERMEDIATE) {
                        var blocks = new org.elasticsearch.compute.data.Block[schema.size()];
                        for (int i = 0; i < schema.size(); i++) {
                            blocks[i] = switch (schema.get(i).dataType()) {
                                case INTEGER -> BlockUtils.constantBlock(TestBlockFactory.getNonBreakingInstance(), 2025, 1);
                                case LONG -> BlockUtils.constantBlock(TestBlockFactory.getNonBreakingInstance(), 0L, 1);
                                default -> throw new AssertionError("unexpected intermediate schema attribute: " + schema.get(i));
                            };
                        }
                        pages = List.of(new Page(blocks));
                    }
                    DriverCompletionInfo completionInfo = DriverCompletionInfo.includingProfiles(
                        List.of(),
                        role.name(),
                        "cluster",
                        "node",
                        role.name(),
                        null,
                        profile,
                        0L,
                        new QueryLoad(),
                        0L,
                        false,
                        null,
                        null
                    );
                    listener.onResponse(new Result(schema, pages, null, configuration, completionInfo, null, null));
                };
                PlainActionFuture<Result> future = new PlainActionFuture<>();
                Runnable execute = () -> session.executeSubPlans(
                    optimizedPlan,
                    cfg,
                    FoldContext.small(),
                    new Holder<>(),
                    runner,
                    executionInfo,
                    new EsqlQueryRequest(),
                    optCtx,
                    physicalOptimizer,
                    planTimeProfile,
                    future
                );
                if (testTracker != null) {
                    // Simulate initial planning freezing before executeSubPlans, while an outer measurement stays open.
                    session.planningCpu().meteredCpu(() -> {
                        initialPlanningBurn.run();
                        executionInfo.queryProfile().planningCpuNanos(session.planningCpu().finish());
                        execute.run();
                        future.actionGet(TEST_REQUEST_TIMEOUT);
                    });
                    // Repeated finish() (as in CCS failover / failure handler) must preserve the post-substitution CPU.
                    assertEquals(executionInfo.queryProfile().planningCpuNanos(), session.planningCpu().finish());
                    return future.actionGet(TEST_REQUEST_TIMEOUT);
                } else {
                    execute.run();
                    return future.actionGet(TEST_REQUEST_TIMEOUT);
                }
            } finally {
                clusterService.close();
            }
        } finally {
            terminate(threadPool);
        }
    }
}
