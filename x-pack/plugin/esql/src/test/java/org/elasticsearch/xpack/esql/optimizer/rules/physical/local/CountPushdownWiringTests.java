/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetFieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SplitCoalescer;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.mapper.LocalMapper;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.alias;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;

/**
 * Wiring tests that verify COUNT(*) pushdown works end-to-end through
 * {@link PlannerUtils#localPlan} — the same code path used on data nodes.
 * <p>
 * Unlike {@link PushStatsToExternalSourceTests} which tests the optimizer rule
 * in isolation, these tests exercise the full chain: FragmentExec containing a logical
 * Aggregate → ExternalRelation is mapped, splits are injected, and the physical
 * optimizer runs. This catches regressions where splits lose their statistics during
 * the wiring between split discovery and the optimizer.
 */
public class CountPushdownWiringTests extends ESTestCase {

    private static final ReferenceAttribute AGE = referenceAttribute("age", DataType.INTEGER);

    /**
     * Core scenario: FROM a dataset | STATS c = COUNT(*) with multiple row-group splits.
     * Each split carries per-row-group statistics. The optimizer should replace the
     * AggregateExec → ExternalSourceExec subtree with a LocalSourceExec.
     */
    public void testCountStarPushdownThroughLocalPlan() {
        List<ExternalSplit> splits = createSplitsWithStats(5, 1000L);
        PhysicalPlan result = runLocalPlanWithSplits(countStarAggregate(), splits);

        LocalSourceExec local = as(result, LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(5000L, as(page.getBlock(0), LongBlock.class).getLong(0));
    }

    /**
     * Single-split scenario: one row group with stats.
     */
    public void testCountStarPushdownSingleSplit() {
        List<ExternalSplit> splits = createSplitsWithStats(1, 42_000L);
        PhysicalPlan result = runLocalPlanWithSplits(countStarAggregate(), splits);

        LocalSourceExec local = as(result, LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(42_000L, as(page.getBlock(0), LongBlock.class).getLong(0));
    }

    /**
     * Regression guard: splits without stats must NOT push down. The optimizer
     * should preserve the AggregateExec → ExternalSourceExec subtree.
     */
    public void testCountStarNotPushedWithoutSplitStats() {
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            splits.add(
                new FileSplit("file", StoragePath.of("file:///split" + i + ".parquet"), 0, 100, ".parquet", Map.of(), Map.of(), null)
            );
        }
        PhysicalPlan result = runLocalPlanWithSplits(countStarAggregate(), splits);

        as(result, AggregateExec.class);
    }

    /**
     * Regression test: CoalescedSplits wrapping FileSplits with stats must still push down.
     * This is the exact scenario that breaks with large S3 Parquet files (>32 row-group splits
     * trigger SplitCoalescer, which wraps FileSplits in CoalescedSplit).
     */
    public void testCountStarPushdownWithCoalescedSplits() {
        List<ExternalSplit> fileSplits = createSplitsWithStats(50, 200L);
        List<ExternalSplit> coalesced = SplitCoalescer.coalesce(fileSplits);
        assertFalse("coalescing should have fired for 50 splits", coalesced.equals(fileSplits));

        PhysicalPlan result = runLocalPlanWithSplits(countStarAggregate(), coalesced);

        LocalSourceExec local = as(result, LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(10_000L, as(page.getBlock(0), LongBlock.class).getLong(0));
    }

    /**
     * Mixed splits: some with stats, some without. Must NOT push down.
     */
    public void testCountStarNotPushedWithMixedSplitStats() {
        List<ExternalSplit> splits = new ArrayList<>();
        splits.add(fileSplitWithStats(0, 1000L));
        splits.add(new FileSplit("file", StoragePath.of("file:///noStats.parquet"), 0, 100, ".parquet", Map.of(), Map.of(), null));
        splits.add(fileSplitWithStats(2, 2000L));

        PhysicalPlan result = runLocalPlanWithSplits(countStarAggregate(), splits);
        as(result, AggregateExec.class);
    }

    /**
     * Empty splits list: pushdown should use sourceMetadata from the ExternalRelation
     * (the pre-fix behavior where the optimizer sees 0 splits).
     */
    public void testCountStarPushdownWithEmptySplitsUsesSourceMetadata() {
        PhysicalPlan result = runLocalPlanWithSplits(countStarAggregate(), List.of());

        LocalSourceExec local = as(result, LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(99_000L, as(page.getBlock(0), LongBlock.class).getLong(0));
    }

    /**
     * INITIAL mode (data node): intermediate blocks should have (value, seen) pairs.
     */
    public void testCountStarInitialModeThroughLocalPlan() {
        List<ExternalSplit> splits = createSplitsWithStats(3, 500L);
        Aggregate logicalAgg = countStarAggregate();

        PhysicalPlan mapped = LocalMapper.INSTANCE.map(logicalAgg);
        AggregateExec aggExec = as(mapped, AggregateExec.class);
        assertEquals(AggregatorMode.INITIAL, aggExec.getMode());

        FormatReaderRegistry registry = buildParquetRegistry();
        PhysicalPlan result = runLocalPlanWithSplitsAndRegistry(logicalAgg, splits, registry);

        LocalSourceExec local = as(result, LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(2, page.getBlockCount());
        assertEquals(1500L, as(page.getBlock(0), LongBlock.class).getLong(0));
    }

    // ---- canSkipSplitDiscovery tests ----

    /**
     * A pure ungrouped COUNT(*) over ExternalRelation with complete sourceMetadata stats
     * qualifies for skipping split discovery. {@code ComputeService.executePlan} consults this
     * predicate before scheduling Phase-2: a true result means no footer/probe work and
     * {@code splitDiscoveryNanos} stays 0.
     */
    public void testCanSkipSplitDiscoveryForCountStar() {
        Aggregate agg = countStarAggregate();
        FragmentExec fragment = new FragmentExec(agg);
        assertTrue(
            "should skip split discovery for COUNT(*) with complete stats",
            ComputeService.canSkipSplitDiscovery(fragment, buildParquetRegistry())
        );
    }

    /**
     * Foldable ungrouped COUNT(*) must stay eager even when {@code external_paged_reducers} is on.
     * {@code canSkipSplitDiscovery} is the coordinator-time oracle; do not page that plan.
     */
    public void testRequestPagedListingFalseWhenCanSkipSplitDiscovery() {
        QueryPragmas paged = new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true)
                .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "coordinator_only")
                .build()
        );
        FragmentExec fragment = new FragmentExec(countStarAggregate());
        FormatReaderRegistry registry = buildParquetRegistry();
        assertTrue(ComputeService.canSkipSplitDiscovery(fragment, registry));
        assertFalse(ComputeService.requestPagedListing(fragment, paged, DiscoveryNodes.EMPTY_NODES, null, registry));
    }

    /**
     * An ExternalRelation with STATS_PARTIAL=true must NOT skip split discovery.
     */
    public void testCannotSkipSplitDiscoveryWhenStatsPartial() {
        List<Attribute> attrs = List.of(referenceAttribute("x", DataType.INTEGER));
        Map<String, Object> sourceMetadata = new HashMap<>();
        sourceMetadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 50_000L);
        sourceMetadata.put(SourceStatisticsSerializer.STATS_PARTIAL, Boolean.TRUE);

        SourceMetadata metadata = stubMetadata(attrs, sourceMetadata);
        ExternalRelation external = new ExternalRelation(
            Source.EMPTY,
            "file:///test.parquet",
            metadata,
            attrs,
            FileList.UNRESOLVED,
            Map.of()
        );
        Alias countAlias = alias("c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        Aggregate agg = new Aggregate(Source.EMPTY, external, List.of(), List.of(countAlias));
        FragmentExec fragment = new FragmentExec(agg);

        assertFalse("should not skip with STATS_PARTIAL=true", ComputeService.canSkipSplitDiscovery(fragment, buildParquetRegistry()));
    }

    /**
     * An ExternalRelation without a row count in sourceMetadata must NOT skip split discovery.
     */
    public void testCannotSkipSplitDiscoveryWhenNoRowCount() {
        List<Attribute> attrs = List.of(referenceAttribute("x", DataType.INTEGER));
        SourceMetadata metadata = stubMetadata(attrs, Map.of());
        ExternalRelation external = new ExternalRelation(
            Source.EMPTY,
            "file:///test.parquet",
            metadata,
            attrs,
            FileList.UNRESOLVED,
            Map.of()
        );
        Alias countAlias = alias("c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        Aggregate agg = new Aggregate(Source.EMPTY, external, List.of(), List.of(countAlias));
        FragmentExec fragment = new FragmentExec(agg);

        assertFalse("should not skip with no row count", ComputeService.canSkipSplitDiscovery(fragment, buildParquetRegistry()));
    }

    /**
     * An aggregate WITH groupings (BY clause) cannot push down, so split discovery must run.
     */
    public void testCannotSkipSplitDiscoveryWithGroupings() {
        List<Attribute> attrs = List.of(referenceAttribute("x", DataType.INTEGER), AGE);
        Map<String, Object> sourceMetadata = new HashMap<>();
        sourceMetadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 99_000L);

        SourceMetadata metadata = stubMetadata(attrs, sourceMetadata);
        ExternalRelation external = new ExternalRelation(
            Source.EMPTY,
            "file:///test.parquet",
            metadata,
            attrs,
            FileList.UNRESOLVED,
            Map.of()
        );
        Alias countAlias = alias("c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        Aggregate agg = new Aggregate(Source.EMPTY, external, List.of(AGE), List.of(countAlias, AGE));
        FragmentExec fragment = new FragmentExec(agg);

        assertFalse("should not skip with groupings", ComputeService.canSkipSplitDiscovery(fragment, buildParquetRegistry()));
    }

    /**
     * Ungrouped SUM over ExternalRelation must NOT skip split discovery: the format reader
     * cannot push SUM from file metadata, so the optimizer leaves the AggregateExec in
     * place and execution needs real splits to read data efficiently.
     */
    public void testCannotSkipSplitDiscoveryForNonPushableAggregate() {
        List<Attribute> attrs = List.of(referenceAttribute("x", DataType.INTEGER), AGE);
        Map<String, Object> sourceMetadata = new HashMap<>();
        sourceMetadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 99_000L);

        SourceMetadata metadata = stubMetadata(attrs, sourceMetadata);
        ExternalRelation external = new ExternalRelation(
            Source.EMPTY,
            "file:///test.parquet",
            metadata,
            attrs,
            FileList.UNRESOLVED,
            Map.of()
        );
        Alias sumAlias = alias("s", new Sum(Source.EMPTY, AGE));
        Aggregate agg = new Aggregate(Source.EMPTY, external, List.of(), List.of(sumAlias));
        FragmentExec fragment = new FragmentExec(agg);

        assertFalse(
            "should not skip with non-pushable aggregate (SUM)",
            ComputeService.canSkipSplitDiscovery(fragment, buildParquetRegistry())
        );
    }

    /**
     * Mixed pushable + non-pushable aggregates (e.g. {@code COUNT(*), SUM(x)}) must NOT skip
     * split discovery: the optimizer can only push the whole tuple together.
     */
    public void testCannotSkipSplitDiscoveryForMixedAggregates() {
        List<Attribute> attrs = List.of(referenceAttribute("x", DataType.INTEGER), AGE);
        Map<String, Object> sourceMetadata = new HashMap<>();
        sourceMetadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 99_000L);

        SourceMetadata metadata = stubMetadata(attrs, sourceMetadata);
        ExternalRelation external = new ExternalRelation(
            Source.EMPTY,
            "file:///test.parquet",
            metadata,
            attrs,
            FileList.UNRESOLVED,
            Map.of()
        );
        Alias countAlias = alias("c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        Alias sumAlias = alias("s", new Sum(Source.EMPTY, AGE));
        Aggregate agg = new Aggregate(Source.EMPTY, external, List.of(), List.of(countAlias, sumAlias));
        FragmentExec fragment = new FragmentExec(agg);

        assertFalse(
            "should not skip when any aggregate is non-pushable",
            ComputeService.canSkipSplitDiscovery(fragment, buildParquetRegistry())
        );
    }

    /**
     * A null format reader registry must conservatively return false (cannot verify
     * pushability without consulting the format reader).
     */
    public void testCannotSkipSplitDiscoveryWithoutRegistry() {
        Aggregate agg = countStarAggregate();
        FragmentExec fragment = new FragmentExec(agg);
        assertFalse("should not skip without a registry", ComputeService.canSkipSplitDiscovery(fragment, null));
    }

    /**
     * An unknown source type must conservatively return false: we can't determine
     * whether the aggregates are pushable.
     */
    public void testCannotSkipSplitDiscoveryForUnknownSourceType() {
        FormatReaderRegistry empty = new FormatReaderRegistry(null);
        Aggregate agg = countStarAggregate();
        FragmentExec fragment = new FragmentExec(agg);
        assertFalse("should not skip for unknown source type", ComputeService.canSkipSplitDiscovery(fragment, empty));
    }

    /**
     * zero-split servability regression: the gate must consult per-column SERVABILITY, not only the type-level
     * {@code canPushAggregates}. {@code MIN(age)} is type-pushable, but with no harvested {@code age} stats
     * the fold rule ({@code PushStatsToExternalSource}) safe-misses. If the gate skipped discovery here
     * while the fold bailed, the query would run a zero-split scan that crashes under union_by_name
     * ({@code SchemaAdaptingIterator} width guard). The gate now shares the fold's resolution, so it declines.
     */
    public void testCannotSkipSplitDiscoveryForMinWithoutServableColumnStats() {
        List<Attribute> attrs = List.of(referenceAttribute("x", DataType.INTEGER), AGE);
        Map<String, Object> sourceMetadata = new HashMap<>();
        sourceMetadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 99_000L);
        // No _stats.columns.age.* -> age's extremum is unservable; the fold would safe-miss.

        SourceMetadata metadata = stubMetadata(attrs, sourceMetadata);
        ExternalRelation external = new ExternalRelation(
            Source.EMPTY,
            "file:///test.parquet",
            metadata,
            attrs,
            FileList.UNRESOLVED,
            Map.of()
        );
        Aggregate agg = new Aggregate(Source.EMPTY, external, List.of(), List.of(alias("m", new Min(Source.EMPTY, AGE))));
        FragmentExec fragment = new FragmentExec(agg);

        assertFalse(
            "must not skip discovery for MIN of a column the fold cannot serve from stats",
            ComputeService.canSkipSplitDiscovery(fragment, buildParquetRegistry())
        );
    }

    /**
     * The counterpart: the fix must ONLY narrow the skip, never expand it. {@code MIN(age)} over a summary
     * that DOES carry servable {@code age} min/max resolves from stats, so skipping discovery is correct and
     * the warm short-circuit is preserved.
     */
    public void testCanSkipSplitDiscoveryForMinOfServableColumn() {
        List<Attribute> attrs = List.of(referenceAttribute("x", DataType.INTEGER), AGE);
        Map<String, Object> sourceMetadata = new HashMap<>();
        sourceMetadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 99_000L);
        sourceMetadata.put("_stats.columns.age.min", 18);
        sourceMetadata.put("_stats.columns.age.max", 99);

        SourceMetadata metadata = stubMetadata(attrs, sourceMetadata);
        ExternalRelation external = new ExternalRelation(
            Source.EMPTY,
            "file:///test.parquet",
            metadata,
            attrs,
            FileList.UNRESOLVED,
            Map.of()
        );
        Aggregate agg = new Aggregate(Source.EMPTY, external, List.of(), List.of(alias("m", new Min(Source.EMPTY, AGE))));
        FragmentExec fragment = new FragmentExec(agg);

        assertTrue(
            "must still skip discovery for MIN of a servable column (fold serves from stats)",
            ComputeService.canSkipSplitDiscovery(fragment, buildParquetRegistry())
        );
    }

    /** The count is not folded for a relation that expands a list, so its files have to be discovered to be read. */
    public void testCannotSkipSplitDiscoveryForAnExpandedList() {
        Aggregate agg = countStarAggregate();
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of()));
        Aggregate expanding = agg.replaceChild(((ExternalRelation) agg.child()).withExpandedList(items));
        assertTrue(ComputeService.canSkipSplitDiscovery(new FragmentExec(agg), buildParquetRegistry()));
        assertFalse(ComputeService.canSkipSplitDiscovery(new FragmentExec(expanding), buildParquetRegistry()));
        // The local plan keeps the aggregate too, which shows that the scan gets the list from the relation.
        as(runLocalPlanWithSplits(expanding, createSplitsWithStats(2, 500L)), AggregateExec.class);
    }

    /** While a dataset's expansion is a step of its own the aggregate is not directly over the relation, so files are discovered. */
    public void testCannotSkipSplitDiscoveryOverADatasetExpansion() {
        Aggregate agg = countStarAggregate();
        ExternalRelation relation = (ExternalRelation) agg.child();
        DatasetFieldAttribute items = DatasetExpansionFixtures.itemsColumn();
        List<Attribute> output = new ArrayList<>(relation.output());
        output.add(items);
        ExternalRelation withItems = relation.withAttributes(output);
        assertTrue(ComputeService.canSkipSplitDiscovery(new FragmentExec(agg.replaceChild(withItems)), buildParquetRegistry()));
        DatasetNestedExpand expand = new DatasetNestedExpand(Source.EMPTY, withItems, items, List.of(), List.of());
        assertFalse(ComputeService.canSkipSplitDiscovery(new FragmentExec(agg.replaceChild(expand)), buildParquetRegistry()));
    }

    /**
     * Multi-file COUNT(*) pushdown: with aggregated sourceMetadata (no STATS_PARTIAL, valid row count),
     * empty splits should resolve to the total row count from sourceMetadata.
     */
    public void testCountStarPushdownWithAggregatedSourceMetadata() {
        // Simulate multi-file sourceMetadata with aggregated stats (no STATS_PARTIAL).
        List<Attribute> attrs = List.of(referenceAttribute("x", DataType.INTEGER), AGE);
        Map<String, Object> sourceMetadata = new HashMap<>();
        sourceMetadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 50_000L);
        sourceMetadata.put(SourceStatisticsSerializer.STATS_FILE_COUNT, 5L);
        // No STATS_PARTIAL — stats are global

        SourceMetadata metadata = stubMetadata(attrs, sourceMetadata);
        ExternalRelation external = new ExternalRelation(
            Source.EMPTY,
            "s3://bucket/*.parquet",
            metadata,
            attrs,
            FileList.UNRESOLVED,
            Map.of()
        );
        Alias countAlias = alias("c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        Aggregate agg = new Aggregate(Source.EMPTY, external, List.of(), List.of(countAlias));

        // With EMPTY splits (as Stage 2 will provide), the optimizer must use sourceMetadata.
        PhysicalPlan result = runLocalPlanWithSplits(agg, List.of());

        LocalSourceExec local = as(result, LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(50_000L, as(page.getBlock(0), LongBlock.class).getLong(0));
    }

    // ---- helpers ----

    private static SourceMetadata stubMetadata(List<Attribute> attrs, Map<String, Object> sourceMetadata) {
        List<DatasetField> columns = ExternalSchema.fieldsOf(attrs);
        return new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return columns;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String location() {
                return "file:///test.parquet";
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return sourceMetadata;
            }

            @Override
            public boolean equals(Object o) {
                return o instanceof SourceMetadata;
            }

            @Override
            public int hashCode() {
                return 1;
            }
        };
    }

    private PhysicalPlan runLocalPlanWithSplits(Aggregate logicalAgg, List<ExternalSplit> splits) {
        return runLocalPlanWithSplitsAndRegistry(logicalAgg, splits, buildParquetRegistry());
    }

    private PhysicalPlan runLocalPlanWithSplitsAndRegistry(
        Aggregate logicalAgg,
        List<ExternalSplit> splits,
        FormatReaderRegistry registry
    ) {
        FragmentExec fragment = new FragmentExec(logicalAgg);

        PhysicalPlan result = PlannerUtils.localPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            null,
            FoldContext.small(),
            fragment,
            SearchStats.EMPTY,
            registry,
            splits,
            null
        );

        return result;
    }

    private static Aggregate countStarAggregate() {
        List<Attribute> attrs = List.of(referenceAttribute("x", DataType.INTEGER), AGE);
        Map<String, Object> sourceMetadata = new HashMap<>();
        sourceMetadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 99_000L);

        List<DatasetField> columns = ExternalSchema.fieldsOf(attrs);
        SourceMetadata metadata = new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return columns;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String location() {
                return "file:///test.parquet";
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return sourceMetadata;
            }

            @Override
            public boolean equals(Object o) {
                return o instanceof SourceMetadata;
            }

            @Override
            public int hashCode() {
                return 1;
            }
        };

        ExternalRelation external = new ExternalRelation(
            Source.EMPTY,
            "file:///test.parquet",
            metadata,
            attrs,
            FileList.UNRESOLVED,
            Map.of()
        );
        Alias countAlias = alias("c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
        return new Aggregate(Source.EMPTY, external, List.of(), List.of(countAlias));
    }

    private static List<ExternalSplit> createSplitsWithStats(int count, long rowsPerSplit) {
        List<ExternalSplit> splits = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            splits.add(fileSplitWithStats(i, rowsPerSplit));
        }
        return splits;
    }

    private static FileSplit fileSplitWithStats(int index, long rowCount) {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, rowCount);
        stats.put(SourceStatisticsSerializer.STATS_SIZE_BYTES, rowCount * 100);
        return new FileSplit(
            "file",
            StoragePath.of("file:///split" + index + ".parquet"),
            index * 1024L,
            1024,
            ".parquet",
            Map.of(),
            Map.of(),
            null,
            stats
        );
    }

    private static FormatReaderRegistry buildParquetRegistry() {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        AggregatePushdownSupport parquetSupport = (aggregates, groupings) -> {
            if (groupings.isEmpty() == false) {
                return AggregatePushdownSupport.Pushability.NO;
            }
            for (Expression agg : aggregates) {
                if (agg instanceof Count || agg instanceof Min || agg instanceof Max) {
                    continue;
                }
                return AggregatePushdownSupport.Pushability.NO;
            }
            return AggregatePushdownSupport.Pushability.YES;
        };
        registry.registerLazy("parquet", (settings, blockFactory) -> new StubFormatReader(parquetSupport), null, null);
        return registry;
    }

    private static class StubFormatReader implements NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final AggregatePushdownSupport support;

        StubFormatReader(AggregatePushdownSupport support) {
            this.support = support;
        }

        @Override
        public SourceMetadata metadata(org.elasticsearch.xpack.esql.datasources.spi.StorageObject object) {
            throw new UnsupportedOperationException();
        }

        @Override
        public org.elasticsearch.compute.operator.CloseableIterator<Page> read(
            org.elasticsearch.xpack.esql.datasources.spi.StorageObject object,
            org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext context
        ) {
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
        public AggregatePushdownSupport aggregatePushdownSupport() {
            return support;
        }

        @Override
        public void close() {}
    }
}
