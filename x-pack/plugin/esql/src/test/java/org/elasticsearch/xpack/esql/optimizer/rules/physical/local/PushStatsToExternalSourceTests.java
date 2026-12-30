/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.aggregation.AggregatorFunction;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.CoalescedSplit;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SplitStats;
import org.elasticsearch.xpack.esql.datasources.TextAggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinct;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.scalar.math.Abs;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.ToLower;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.planner.AbstractPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.ToAggregator;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.alias;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.equalsOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.greaterThanOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.lessThanOrEqualOf;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.of;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.hamcrest.Matchers.instanceOf;

public class PushStatsToExternalSourceTests extends ESTestCase {

    private static final ReferenceAttribute DATE = referenceAttribute("date", DataType.KEYWORD);
    private static final ReferenceAttribute AGE = referenceAttribute("age", DataType.INTEGER);
    private static final ReferenceAttribute SCORE = referenceAttribute("score", DataType.DOUBLE);
    private static final ReferenceAttribute SALARY = referenceAttribute("salary", DataType.INTEGER);

    public void testCountStarPushedDown() {
        var agg = aggregateExec(externalSource(statsMetadata(1000L, null, null, null)), countStarAlias());

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(1, local.output().size());
        Page page = local.supplier().get();
        assertNotNull(page);
        assertEquals(1, page.getPositionCount());
        assertEquals(1000L, as(page.getBlock(0), LongBlock.class).getLong(0));
    }

    /**
     * Page-1 stats would fold {@code COUNT(*)} to 1000. A listing continuation means later pages
     * exist, so the fold must refuse rather than return the page-1 count.
     */
    public void testNotPushedWithListingContinuation() {
        ExternalSourceExec ext = externalSource(statsMetadata(1000L, null, null, null)).withListingContinuation(listingContinuation());
        var agg = aggregateExec(ext, countStarAlias());
        PhysicalPlan result = applyRule(agg);
        as(result, AggregateExec.class);
        assertSame(agg, result);
    }

    public void testNotPushedWithListingContinuationInInitialMode() {
        ExternalSourceExec ext = externalSource(statsMetadata(1000L, null, null, null)).withListingContinuation(listingContinuation());
        var agg = aggregateExec(
            AggregatorMode.INITIAL,
            ext,
            countStarAlias(),
            alias("mn", new Min(Source.EMPTY, AGE)),
            alias("mx", new Max(Source.EMPTY, AGE))
        );
        PhysicalPlan result = applyRule(agg);
        AggregateExec aggResult = as(result, AggregateExec.class);
        ExternalSourceExec stamped = as(aggResult.child(), ExternalSourceExec.class);
        assertNotNull(
            "INITIAL mode with listingContinuation must stamp PagedStatsFoldSpec",
            stamped.listingContinuation().pagedStatsFoldSpec()
        );
        assertEquals(3, stamped.listingContinuation().pagedStatsFoldSpec().resolvedAggregates().size());
        assertSame("re-applying PushStatsToExternalSource must be idempotent", result, applyRule(aggResult));
    }

    public void testPagedStatsFoldSpecResolvesAliasAndRefusesIneligibleShapes() {
        ExternalSourceExec ext = externalSource(statsMetadata(1000L, "age", 50L, null)).withListingContinuation(listingContinuation());
        Alias evalAlias = alias("a", AGE);
        EvalExec eval = new EvalExec(Source.EMPTY, ext, List.of(evalAlias));
        ReferenceAttribute aliasedAge = (ReferenceAttribute) evalAlias.toAttribute();
        var aliasedAgg = aggregateExec(
            AggregatorMode.INITIAL,
            eval,
            countFieldAlias(aliasedAge),
            alias("mn", new Min(Source.EMPTY, aliasedAge)),
            alias("mx", new Max(Source.EMPTY, aliasedAge))
        );
        AggregateExec stampedPlan = as(applyRule(aliasedAgg), AggregateExec.class);
        ExternalSourceExec stampedExt = as(as(stampedPlan.child(), EvalExec.class).child(), ExternalSourceExec.class);
        assertNotNull(stampedExt.listingContinuation().pagedStatsFoldSpec());
        assertEquals(AGE, as(stampedExt.listingContinuation().pagedStatsFoldSpec().resolvedAggregates().get(1), Min.class).field());

        // Filtered query must NOT stamp PagedStatsFoldSpec.
        FilterExec filtered = new FilterExec(Source.EMPTY, ext, new LessThan(Source.EMPTY, AGE, Literal.integer(Source.EMPTY, 10), null));
        AggregateExec filteredAgg = aggregateExec(AggregatorMode.INITIAL, filtered, countStarAlias());
        assertSame(filteredAgg, applyRule(filteredAgg));

        // Grouped query must NOT stamp PagedStatsFoldSpec.
        List<Attribute> groupedAttrs = AbstractPhysicalOperationProviders.intermediateAttributes(List.of(countStarAlias()), List.of(AGE));
        AggregateExec groupedAgg = new AggregateExec(
            Source.EMPTY,
            ext,
            List.of(AGE),
            List.of(countStarAlias()),
            AggregatorMode.INITIAL,
            groupedAttrs,
            null
        );
        assertSame(groupedAgg, applyRule(groupedAgg));

        // Unsupported aggregate (SUM) must NOT stamp PagedStatsFoldSpec.
        Alias sumAlias = alias("sm", new Sum(Source.EMPTY, AGE));
        AggregateExec sumAgg = aggregateExec(AggregatorMode.INITIAL, ext, countStarAlias(), sumAlias);
        assertSame(sumAgg, applyRule(sumAgg));

        // Per-aggregate WHERE filter must NOT stamp PagedStatsFoldSpec.
        Alias filteredCount = alias(
            "cf",
            new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")).withFilter(
                new LessThan(Source.EMPTY, AGE, Literal.integer(Source.EMPTY, 0), null)
            )
        );
        AggregateExec perAggFiltered = aggregateExec(AggregatorMode.INITIAL, ext, filteredCount);
        assertSame(perAggFiltered, applyRule(perAggFiltered));

        // Scan-only pushed predicate must NOT stamp PagedStatsFoldSpec.
        ExternalSourceExec pushedExt = ext.withPushedFilter("opaque");
        AggregateExec pushedAgg = aggregateExec(AggregatorMode.INITIAL, pushedExt, countStarAlias());
        assertSame(pushedAgg, applyRule(pushedAgg));

        // Non-RangeAwareFormatReader (text formats) must NOT stamp PagedStatsFoldSpec.
        AggregateExec textCountAgg = aggregateExec(AggregatorMode.INITIAL, ext, countStarAlias());
        assertSame(textCountAgg, applyRuleText(textCountAgg));
    }

    public void testNotPushedWithDynamicSplitSource() {
        var agg = aggregateExec(AggregatorMode.INITIAL, externalSource(statsMetadata(1000L, null, null, null)), countStarAlias());
        var dynamicCtx = new LocalPhysicalOptimizerContext(
            null,
            null,
            null,
            null,
            null,
            new ExternalOptimizerContext(buildParquetRegistry(), true)
        );
        PhysicalPlan result = new PushStatsToExternalSource().apply(agg, dynamicCtx);
        as(result, AggregateExec.class);
        assertSame(agg, result);
    }

    public void testCountFieldPushedDown() {
        var agg = aggregateExec(externalSource(statsMetadata(1000L, "age", 50L, null)), countFieldAlias(AGE));

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(950L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testCountFieldWithoutColumnEntriesPushedAsImplicitNullCount() {
        // Under the "implicit nulls" contract, a metadata map with rowCount but no
        // _stats.columns.age.* entries means the column is absent from this scope:
        // columnNullCount("age") returns rowCount and COUNT(age) resolves to 0.
        Map<String, Object> metadata = new HashMap<>();
        metadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 1000L);
        var agg = aggregateExec(externalSource(metadata), countFieldAlias(AGE));

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(0L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    /**
     * Same shape as {@link #testCountFieldWithoutColumnEntriesPushedAsImplicitNullCount}, but the source is a
     * text format ({@link TextAggregatePushdownSupport} declares {@code appliesImplicitNullsForAbsentColumn() ==
     * false}). For text an absent column key means "not harvested," not "all-null," so {@code rowCount - rowCount
     * = 0} would be wrong. The rule must apply the safe-miss — leaving the {@code AggregateExec} in place for a
     * re-scan rather than serving 0.
     */
    public void testTextFormatCountFieldWithoutColumnEntriesSafeMisses() {
        Map<String, Object> metadata = new HashMap<>();
        metadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 1000L);
        var agg = aggregateExec(externalSource(metadata), countFieldAlias(AGE));

        // Not rewritten to a LocalSourceExec: the rule safe-misses and the AggregateExec stays for a re-scan.
        as(applyRuleText(agg), AggregateExec.class);
    }

    public void testNotPushedWithNullFormatReaderRegistry() {
        var agg = aggregateExec(externalSource(statsMetadata(1000L, null, null, null)), countStarAlias());

        // NONE context carries no registry: consulting external capabilities is impossible, so the rule bails
        // (the ExternalOptimizerContext.NONE contract).
        as(new PushStatsToExternalSource().apply(agg, nullRegistryContext()), AggregateExec.class);
    }

    public void testMinPushedDown() {
        Map<String, Object> metadata = statsMetadata(100L, "age", 0L, null);
        metadata.put("_stats.columns.age.min", 18);
        var agg = aggregateExec(externalSource(metadata), alias("m", new Min(Source.EMPTY, AGE)));

        as(applyRule(agg), LocalSourceExec.class);
    }

    public void testMaxPushedDown() {
        Map<String, Object> metadata = statsMetadata(100L, "age", 0L, null);
        metadata.put("_stats.columns.age.max", 99);
        var agg = aggregateExec(externalSource(metadata), alias("m", new Max(Source.EMPTY, AGE)));

        as(applyRule(agg), LocalSourceExec.class);
    }

    /**
     * ORC's IntegerColumnStatistics returns {@code long} for all integer stats, even for INT32 columns.
     * The block type must match the ESQL column type (INTEGER -> IntBlock), not the Java stat type.
     */
    public void testMaxWithLongStatForIntegerColumnProducesIntBlock() {
        Map<String, Object> metadata = statsMetadata(100L, "salary", 0L, null);
        metadata.put("_stats.columns.salary.max", 150000L);
        var agg = aggregateExec(externalSource(metadata), alias("m", new Max(Source.EMPTY, SALARY)));

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        Block block = local.supplier().get().getBlock(0);
        assertThat("Long stat for INTEGER column must produce IntBlock", block, instanceOf(IntBlock.class));
        assertEquals(150000, ((IntBlock) block).getInt(0));
    }

    public void testMultipleAggsPushedDown() {
        Map<String, Object> metadata = statsMetadata(500L, "score", 10L, null);
        metadata.put("_stats.columns.score.min", 1.0);
        metadata.put("_stats.columns.score.max", 100.0);

        var agg = aggregateExec(
            externalSource(metadata),
            countStarAlias(),
            alias("mn", new Min(Source.EMPTY, SCORE)),
            alias("mx", new Max(Source.EMPTY, SCORE))
        );

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(3, local.output().size());
    }

    // --- INITIAL mode: output schema must match AggregateExec.output() (regression for VerificationException) ---

    public void testCountStarPushedInInitialMode() {
        var agg = aggregateExec(AggregatorMode.INITIAL, externalSource(statsMetadata(1000L, null, null, null)), countStarAlias());
        List<Attribute> expectedOutput = agg.output();

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals("output must match AggregateExec.output() for INITIAL mode", expectedOutput, local.output());
        assertEquals("block count must match attribute count", local.output().size(), local.supplier().get().getBlockCount());
        Page page = local.supplier().get();
        assertEquals(1000L, as(page.getBlock(0), LongBlock.class).getLong(0));
        assertTrue(as(page.getBlock(1), BooleanBlock.class).getBoolean(0));
    }

    public void testMultiAggPushedInInitialMode() {
        Map<String, Object> metadata = statsMetadata(500L, "score", 10L, null);
        metadata.put("_stats.columns.score.min", 1.0);
        metadata.put("_stats.columns.score.max", 100.0);

        var agg = aggregateExec(
            AggregatorMode.INITIAL,
            externalSource(metadata),
            countStarAlias(),
            alias("mn", new Min(Source.EMPTY, SCORE)),
            alias("mx", new Max(Source.EMPTY, SCORE))
        );
        List<Attribute> expectedOutput = agg.output();

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals("output must match AggregateExec.output() for INITIAL mode", expectedOutput, local.output());
        assertEquals("block count must match attribute count", local.output().size(), local.supplier().get().getBlockCount());
    }

    public void testNotPushedInFinalMode() {
        var agg = aggregateExec(AggregatorMode.FINAL, externalSource(statsMetadata(500L, null, null, null)), countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testNotPushedWithGroupings() {
        ExternalSourceExec ext = externalSource(statsMetadata(1000L, null, null, null));
        ReferenceAttribute groupField = referenceAttribute("dept", DataType.KEYWORD);
        var agg = new AggregateExec(
            Source.EMPTY,
            ext,
            List.of(groupField),
            List.of(countStarAlias()),
            AggregatorMode.SINGLE,
            List.of(),
            null
        );

        as(applyRule(agg), AggregateExec.class);
    }

    public void testNotPushedWithoutStats() {
        var agg = aggregateExec(externalSource(Map.of()), countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testNotPushedWhenSourceHasScanPredicates() {
        ExternalSourceExec ext = new ExternalSourceExec(
            Source.EMPTY,
            "file:///test.parquet",
            "parquet",
            defaultAttrs(),
            Map.of(),
            statsMetadata(1000L, null, null, null),
            new Object(),
            List.of(greaterThanOf(AGE, new Literal(Source.EMPTY, 0, DataType.INTEGER))),
            FormatReader.NO_LIMIT,
            null,
            null,
            Map.of(),
            List.of()
        );
        var agg = aggregateExec(ext, countStarAlias());
        AggregateExec unchanged = as(applyRule(agg), AggregateExec.class);
        assertSame(agg, unchanged);
    }

    public void testNotPushedWithMultipleSplitsWithoutStats() {
        ExternalSourceExec ext = externalSourceWithSplits(statsMetadata(1000L, null, null, null), (SplitStats[]) null);
        var agg = aggregateExec(ext, countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testPushedWithMultipleSplitsWithStats() {
        ExternalSourceExec ext = externalSourceWithSplits(
            Map.of(),
            buildSplitStats(100L, null, null, null),
            buildSplitStats(200L, null, null, null),
            buildSplitStats(300L, null, null, null)
        );
        var agg = aggregateExec(ext, countStarAlias());

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(600L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testNotPushedWithListingContinuationOnMultiSplit() {
        ExternalSourceExec ext = externalSourceWithSplits(
            Map.of(),
            buildSplitStats(100L, null, null, null),
            buildSplitStats(200L, null, null, null),
            buildSplitStats(300L, null, null, null)
        ).withListingContinuation(listingContinuation());
        var agg = aggregateExec(ext, countStarAlias());
        PhysicalPlan result = applyRule(agg);
        as(result, AggregateExec.class);
        assertSame(agg, result);
    }

    public void testNotPushedWithMixedStatsAndNoStats() {
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), buildSplitStats(100L, null, null, null), null);
        var agg = aggregateExec(ext, countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testMinMaxPushedWithMultipleSplitsWithStats() {
        SplitStats stats1 = buildSplitStatsWithMinMax("age", 18, 50, 100L, 5L);
        SplitStats stats2 = buildSplitStatsWithMinMax("age", 22, 65, 200L, 10L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), stats1, stats2);

        var agg = aggregateExec(ext, alias("mn", new Min(Source.EMPTY, AGE)), alias("mx", new Max(Source.EMPTY, AGE)));

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(2, local.output().size());
        Page page = local.supplier().get();
        assertEquals(18, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(65, as(page.getBlock(1), IntBlock.class).getInt(0));
    }

    public void testPushedWithSingleSplit() {
        Map<String, Object> listing = statsMetadata(1000L, null, null, null);
        listing.put(SourceStatisticsSerializer.STATS_FILE_COUNT, 1L);
        ExternalSourceExec ext = externalSourceWithSplits(listing, (SplitStats) null);
        var agg = aggregateExec(ext, countStarAlias());

        as(applyRule(agg), LocalSourceExec.class);
    }

    public void testNotPushedForHeadRangeSliceWithListingFileCountOne() {
        Map<String, Object> listing = statsMetadata(1000L, null, null, null);
        listing.put(SourceStatisticsSerializer.STATS_FILE_COUNT, 1L);
        FileSplit head = new FileSplit(
            "parquet",
            StoragePath.of("file:///ranged.parquet"),
            0,
            50,
            "parquet",
            Map.of("_range_split", "true"),
            Map.of(),
            null,
            null
        );
        ExternalSourceExec ext = new ExternalSourceExec(
            Source.EMPTY,
            "file:///ranged.parquet",
            "parquet",
            defaultAttrs(),
            Map.of(),
            listing,
            null,
            null
        ).withSplits(List.of(head));
        var agg = aggregateExec(ext, countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testMinWithoutStatsNotPushed() {
        var agg = aggregateExec(externalSource(statsMetadata(100L, null, null, null)), alias("m", new Min(Source.EMPTY, AGE)));

        as(applyRule(agg), AggregateExec.class);
    }

    public void testMaxWithoutStatsNotPushed() {
        var agg = aggregateExec(externalSource(statsMetadata(100L, null, null, null)), alias("m", new Max(Source.EMPTY, AGE)));

        as(applyRule(agg), AggregateExec.class);
    }

    public void testNotPushedWhenSourceHasPushedFilter() {
        ExternalSourceExec ext = new ExternalSourceExec(
            Source.EMPTY,
            "file:///test.parquet",
            "parquet",
            defaultAttrs(),
            Map.of(),
            statsMetadata(1000L, null, null, null),
            "some_pushed_filter",
            null
        );
        var agg = aggregateExec(ext, countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testSerializerRoundTrip() {
        Map<String, Object> original = new HashMap<>();
        original.put("existing_key", "value");

        Map<String, Object> enriched = SourceStatisticsSerializer.embedStatistics(original, new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return OptionalLong.of(42);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.of(1024);
            }

            @Override
            public Optional<Map<String, SourceStatistics.ColumnStatistics>> columnStatistics() {
                return Optional.of(Map.of("col1", new SourceStatistics.ColumnStatistics() {
                    @Override
                    public OptionalLong nullCount() {
                        return OptionalLong.of(5);
                    }

                    @Override
                    public OptionalLong distinctCount() {
                        return OptionalLong.empty();
                    }

                    @Override
                    public Optional<Object> minValue() {
                        return Optional.of(10);
                    }

                    @Override
                    public Optional<Object> maxValue() {
                        return Optional.of(100);
                    }
                }));
            }
        });

        assertEquals("value", enriched.get("existing_key"));
        assertEquals(42L, enriched.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals(1024L, enriched.get(SourceStatisticsSerializer.STATS_SIZE_BYTES));
        assertEquals(Long.valueOf(42L), SourceStatisticsSerializer.extractRowCount(enriched));
        assertEquals(Long.valueOf(5L), SourceStatisticsSerializer.extractColumnNullCount(enriched, "col1"));
        assertEquals(10, SourceStatisticsSerializer.extractColumnMin(enriched, "col1"));
        assertEquals(100, SourceStatisticsSerializer.extractColumnMax(enriched, "col1"));
    }

    // --- EvalExec intermediate node tests ---

    public void testCountStarPushedThroughEval() {
        EvalExec eval = evalWithSimpleAlias(externalSource(statsMetadata(1000L, "age", 0L, null)), "age_years", "age");
        var agg = aggregateExec(eval, countStarAlias());

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(1000L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testCountFieldPushedThroughEval() {
        Alias evalAlias = alias("age_years", AGE);
        EvalExec eval = new EvalExec(Source.EMPTY, externalSource(statsMetadata(1000L, "age", 50L, null)), List.of(evalAlias));
        var agg = aggregateExec(eval, countFieldAlias((ReferenceAttribute) evalAlias.toAttribute()));

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(950L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testMinPushedThroughEval() {
        Map<String, Object> metadata = statsMetadata(100L, "age", 0L, null);
        metadata.put("_stats.columns.age.min", 18);
        Alias evalAlias = alias("age_years", AGE);
        EvalExec eval = new EvalExec(Source.EMPTY, externalSource(metadata), List.of(evalAlias));
        var agg = aggregateExec(eval, alias("m", new Min(Source.EMPTY, evalAlias.toAttribute())));

        as(applyRule(agg), LocalSourceExec.class);
    }

    public void testMaxPushedThroughEval() {
        Map<String, Object> metadata = statsMetadata(100L, "age", 0L, null);
        metadata.put("_stats.columns.age.max", 99);
        Alias evalAlias = alias("age_years", AGE);
        EvalExec eval = new EvalExec(Source.EMPTY, externalSource(metadata), List.of(evalAlias));
        var agg = aggregateExec(eval, alias("m", new Max(Source.EMPTY, evalAlias.toAttribute())));

        as(applyRule(agg), LocalSourceExec.class);
    }

    public void testMultipleAggsPushedThroughEval() {
        Map<String, Object> metadata = statsMetadata(500L, "age", 10L, null);
        metadata.put("_stats.columns.age.min", 1);
        metadata.put("_stats.columns.age.max", 100);
        Alias evalAlias = alias("age_years", AGE);
        EvalExec eval = new EvalExec(Source.EMPTY, externalSource(metadata), List.of(evalAlias));
        ReferenceAttribute aliasedField = (ReferenceAttribute) evalAlias.toAttribute();
        var agg = aggregateExec(
            eval,
            countStarAlias(),
            alias("mn", new Min(Source.EMPTY, aliasedField)),
            alias("mx", new Max(Source.EMPTY, aliasedField))
        );

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(3, local.output().size());
    }

    public void testNotPushedThroughEvalWithComputedExpression() {
        Map<String, Object> metadata = statsMetadata(100L, "age", 0L, null);
        metadata.put("_stats.columns.age.min", 18);
        Alias computedAlias = alias("computed_val", new Abs(Source.EMPTY, AGE));
        EvalExec eval = new EvalExec(Source.EMPTY, externalSource(metadata), List.of(computedAlias));
        var agg = aggregateExec(eval, alias("m", new Min(Source.EMPTY, computedAlias.toAttribute())));

        as(applyRule(agg), AggregateExec.class);
    }

    public void testNotPushedWithGroupingsThroughEval() {
        Alias evalAlias = alias("age_years", AGE);
        EvalExec eval = new EvalExec(Source.EMPTY, externalSource(statsMetadata(1000L, null, null, null)), List.of(evalAlias));
        ReferenceAttribute groupField = (ReferenceAttribute) evalAlias.toAttribute();
        var agg = new AggregateExec(
            Source.EMPTY,
            eval,
            List.of(groupField),
            List.of(countStarAlias()),
            AggregatorMode.SINGLE,
            List.of(),
            null
        );

        as(applyRule(agg), AggregateExec.class);
    }

    // --- ProjectExec intermediate node tests ---

    public void testMinPushedThroughProject() {
        Map<String, Object> metadata = statsMetadata(100L, "salary", 0L, null);
        metadata.put("_stats.columns.salary.min", 30000);
        Alias renameAlias = alias("pay", SALARY);
        ProjectExec project = new ProjectExec(Source.EMPTY, externalSource(metadata), List.of(renameAlias));
        var agg = aggregateExec(project, alias("m", new Min(Source.EMPTY, renameAlias.toAttribute())));

        as(applyRule(agg), LocalSourceExec.class);
    }

    public void testMultipleAggsPushedThroughProject() {
        Map<String, Object> metadata = statsMetadata(100L, "salary", 0L, null);
        metadata.put("_stats.columns.salary.min", 30000);
        metadata.put("_stats.columns.salary.max", 150000);
        Alias renameAlias = alias("pay", SALARY);
        ProjectExec project = new ProjectExec(Source.EMPTY, externalSource(metadata), List.of(renameAlias));
        ReferenceAttribute payRef = (ReferenceAttribute) renameAlias.toAttribute();
        var agg = aggregateExec(project, alias("mn", new Min(Source.EMPTY, payRef)), alias("mx", new Max(Source.EMPTY, payRef)));

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(2, local.output().size());
    }

    public void testCountStarPushedThroughProject() {
        Alias renameAlias = alias("pay", SALARY);
        ProjectExec project = new ProjectExec(Source.EMPTY, externalSource(statsMetadata(1000L, null, null, null)), List.of(renameAlias));
        var agg = aggregateExec(project, countStarAlias());

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(1000L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    // --- cross-type stats merge tests (UNION_BY_NAME type widening) ---

    /**
     * When splits come from files with different physical types for the same column
     * (e.g. INTEGER in file A, LONG in file B after UNION_BY_NAME widening), the
     * optimizer should correctly merge Integer and Long stats and push down MIN/MAX.
     */
    public void testMinMaxWithCrossTypeStatsAcrossSplits() {
        SplitStats split1 = buildSplitStatsWithMinMax("salary", 30000, 80000, 500L, 0L);
        SplitStats split2 = buildSplitStatsWithMinMax("salary", 25000L, 90000L, 500L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1, split2);
        var agg = aggregateExec(ext, alias("mn", new Min(Source.EMPTY, SALARY)), alias("mx", new Max(Source.EMPTY, SALARY)));

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(2, local.output().size());
        Page page = local.supplier().get();
        assertNotNull(page);
        // Min(Integer(30000), Long(25000)) → Long(25000), coerced to Integer block by buildBlock
        assertEquals(25000, as(page.getBlock(0), IntBlock.class).getInt(0));
        // Max(Integer(80000), Long(90000)) → Long(90000), coerced to Integer block by buildBlock
        assertEquals(90000, as(page.getBlock(1), IntBlock.class).getInt(0));
    }

    public void testMinMaxWithCrossTypeIntegerDoubleStatsAcrossSplits() {
        SplitStats split1 = buildSplitStatsWithMinMax("score", 3, 80, 500L, 0L);
        SplitStats split2 = buildSplitStatsWithMinMax("score", 1.5, 99.9, 500L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1, split2);
        var agg = aggregateExec(ext, alias("mn", new Min(Source.EMPTY, SCORE)), alias("mx", new Max(Source.EMPTY, SCORE)));

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(2, local.output().size());
        Page page = local.supplier().get();
        assertNotNull(page);
        // Min(Integer(3), Double(1.5)) → Double(1.5), coerced to DoubleBlock
        assertEquals(1.5, as(page.getBlock(0), DoubleBlock.class).getDouble(0), 0.001);
        // Max(Integer(80), Double(99.9)) → Double(99.9), coerced to DoubleBlock
        assertEquals(99.9, as(page.getBlock(1), DoubleBlock.class).getDouble(0), 0.001);
    }

    /**
     * When splits have incompatible stat types (Long + Double), merged stats are cleared
     * to null and pushdown must NOT produce a misleading constant. The rule should fall
     * back to the original aggregate.
     */
    public void testMinMaxWithIncompatibleLongDoubleStatsDoesNotPushDown() {
        SplitStats split1 = buildSplitStatsWithMinMax("score", 10L, 50L, 500L, 0L);
        SplitStats split2 = buildSplitStatsWithMinMax("score", 5.0, 60.0, 500L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1, split2);
        var agg = aggregateExec(ext, alias("mn", new Min(Source.EMPTY, SCORE)), alias("mx", new Max(Source.EMPTY, SCORE)));

        PhysicalPlan result = applyRule(agg);
        // Should NOT be pushed down to LocalSourceExec — stats are incompatible and cleared
        as(result, AggregateExec.class);
    }

    // --- filter tests ---

    public void testCountPushedThroughOrFilterAllResolve() {
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        SplitStats split2 = buildSplitStatsWithMinMax("age", 60L, 80L, 500L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1, split2);
        Expression filterCondition = new Or(Source.EMPTY, greaterThanOf(AGE, of(20)), lessThanOrEqualOf(AGE, of(90)));
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, filterCondition), countStarAlias());

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(1000L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testCountPushedThroughNotFilter() {
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        SplitStats split2 = buildSplitStatsWithMinMax("age", 60L, 80L, 500L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1, split2);
        Expression filterCondition = new Not(Source.EMPTY, greaterThanOf(AGE, of(20)));
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, filterCondition), countStarAlias());

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(0L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testFilteredCountSafeMissesOnPartialWholeFileStats() {
        // Empty splits (skip-discovery) still fold from whole-file cache stats. STATS_PARTIAL must
        // safe-miss exactly as resolveEffectiveStats does — serving the partial row_count would emit
        // a wrong COUNT. A present split without typed stats no longer borrows this map (#161409).
        Map<String, Object> complete = new HashMap<>();
        complete.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 1000L);
        complete.put(SourceStatisticsSerializer.columnMinKey("age"), 30L);
        complete.put(SourceStatisticsSerializer.columnMaxKey("age"), 50L);
        complete.put(SourceStatisticsSerializer.columnNullCountKey("age"), 0L);
        // value_count == rowCount is required for MATCH (SplitFilterClassifier.matchableColumn)
        complete.put(SourceStatisticsSerializer.columnValueCountKey("age"), 1000L);
        Expression filterCondition = greaterThanOf(AGE, of(20));

        LocalSourceExec local = as(
            applyRule(aggregateExec(new FilterExec(Source.EMPTY, externalSource(complete), filterCondition), countStarAlias())),
            LocalSourceExec.class
        );
        assertEquals(1000L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));

        Map<String, Object> partial = new HashMap<>(complete);
        partial.put(SourceStatisticsSerializer.STATS_PARTIAL, Boolean.TRUE);
        as(
            applyRule(aggregateExec(new FilterExec(Source.EMPTY, externalSource(partial), filterCondition), countStarAlias())),
            AggregateExec.class
        );
    }

    public void testFilteredInitialCountDoesNotFoldListingMetadataForOneAssignedSplit() {
        Map<String, Object> listing = new HashMap<>();
        listing.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        listing.put(SourceStatisticsSerializer.STATS_FILE_COUNT, 2L);
        listing.put(SourceStatisticsSerializer.columnMinKey("age"), 1L);
        listing.put(SourceStatisticsSerializer.columnMaxKey("age"), 100L);
        listing.put(SourceStatisticsSerializer.columnNullCountKey("age"), 0L);
        listing.put(SourceStatisticsSerializer.columnValueCountKey("age"), 2L);
        ExternalSourceExec ext = externalSourceWithSplits(listing, (SplitStats) null);
        var agg = aggregateExec(AggregatorMode.INITIAL, new FilterExec(Source.EMPTY, ext, greaterThanOf(AGE, of(0))), countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testCountDoesNotFoldOnVirtualIndexIsNotNull() {
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        ExternalMetadataAttribute index = new ExternalMetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD);
        ExternalSourceExec ext = externalSourceWithVirtualIndex(index, split1);
        Expression filterCondition = new IsNotNull(Source.EMPTY, index);
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, filterCondition), countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testCountDoesNotFoldOnAliasedVirtualIndexIsNotNull() {
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        ExternalMetadataAttribute index = new ExternalMetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD);
        ExternalSourceExec ext = externalSourceWithVirtualIndex(index, split1);
        Alias idxAlias = alias("idx", index);
        EvalExec eval = new EvalExec(Source.EMPTY, ext, List.of(idxAlias));
        Expression filterCondition = new IsNotNull(Source.EMPTY, idxAlias.toAttribute());
        var agg = aggregateExec(new FilterExec(Source.EMPTY, eval, filterCondition), countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testCountDoesNotFoldOnComputedVirtualIndexFilter() {
        SplitStats split = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        ExternalMetadataAttribute index = new ExternalMetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD);
        ExternalSourceExec ext = externalSourceWithVirtualIndex(index, split);
        Alias idxAlias = alias("idx", new ToLower(Source.EMPTY, index, TEST_CFG));
        assertComputedFilterNotFolded(ext, idxAlias);
    }

    public void testCountDoesNotFoldOnComputedDataColumnFilter() {
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L));
        assertComputedFilterNotFolded(ext, alias("computed_age", new Abs(Source.EMPTY, AGE)));
    }

    public void testCountFoldsThroughRecheckPushedComparison() {
        // RECHECK attach + FilterExec remainder: classify the filter even though expressions are pushed.
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        SplitStats split2 = buildSplitStatsWithMinMax("age", 60L, 80L, 500L, 0L);
        Expression filterCondition = greaterThanOf(AGE, of(20));
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1, split2).withPushedFilterAndExpressions(
            "opaque-recheck",
            List.of(filterCondition)
        );
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, filterCondition), countStarAlias());

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(1000L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testCoveringMatchPlusCountWhereStaysAggregateExec() {
        assertCoveringMatchRefusesPerAggFilter(countStarWhere(greaterThanOf(AGE, of(0))));
    }

    public void testCoveringMatchPlusMinWhereStaysAggregateExec() {
        assertCoveringMatchRefusesPerAggFilter(alias("mn", new Min(Source.EMPTY, AGE).withFilter(greaterThanOf(AGE, of(0)))));
    }

    public void testCoveringMatchPlusSumWhereStaysAggregateExec() {
        assertCoveringMatchRefusesPerAggFilter(alias("s", new Sum(Source.EMPTY, AGE).withFilter(greaterThanOf(AGE, of(0)))));
    }

    public void testCoveringMatchPlusPushedLimitStaysAggregateExec() {
        SplitStats a = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats b = buildSplitStatsWithMinMax("age", 60, 80, 200L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), a, b).withPushedLimit(50);
        var agg = coveringCount(ext, greaterThanOf(AGE, of(20)));
        PhysicalPlan result = applyRule(agg);
        as(result, AggregateExec.class);
        assertNull(matchInitialPage(result));
        assertEquals(2, remainingSplits(result).size());
    }

    public void testCoveringMatchPlusListingContinuationStaysAggregateExec() {
        SplitStats a = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats b = buildSplitStatsWithMinMax("age", 60, 80, 200L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), a, b).withListingContinuation(listingContinuation());
        var agg = coveringCount(ext, greaterThanOf(AGE, of(20)));
        PhysicalPlan result = applyRule(agg);
        as(result, AggregateExec.class);
        assertNull(matchInitialPage(result));
        assertEquals(2, remainingSplits(result).size());
    }

    public void testLimitExecBelowAggregateStaysAggregateExec() {
        // extractExternalSource does not unwrap LimitExec, so the rule never sees the source.
        SplitStats a = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), a);
        LimitExec limit = new LimitExec(Source.EMPTY, ext, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        var agg = aggregateExec(AggregatorMode.INITIAL, limit, countStarAlias());
        PhysicalPlan result = applyRule(agg);
        as(result, AggregateExec.class);
        assertNull(matchInitialPage(result));
        assertThat(result, instanceOf(AggregateExec.class));
        assertFalse(result instanceof LocalSourceExec);
    }

    public void testLimitExecAboveCoveringUnfilteredStatsStillFolds() {
        SplitStats a = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats b = buildSplitStatsWithMinMax("age", 60, 80, 200L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), a, b);
        var agg = coveringCount(ext, greaterThanOf(AGE, of(20)));
        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(700L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
        LimitExec above = new LimitExec(Source.EMPTY, agg, new Literal(Source.EMPTY, 1, DataType.INTEGER), null);
        assertThat(above.child(), instanceOf(AggregateExec.class));
        assertThat(applyRule((AggregateExec) above.child()), instanceOf(LocalSourceExec.class));
    }

    /**
     * Mixed MATCH + AMBIGUOUS in INITIAL: keep {@code AggregateExec}, leave only the AMBIGUOUS
     * split on the source, and attach an INITIAL MATCH page (COUNT = MATCH rowCounts).
     */
    public void testHybridFoldMatchPlusAmbiguousRange() {
        SplitStats match = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats ambiguous = buildSplitStatsWithMinMax("age", 10, 80, 500L, 0L);
        assertHybridFold(greaterThanOf(AGE, of(20)), match, ambiguous, 30, 50, 500L);
        assertHybridFold(new MvInRange(Source.EMPTY, AGE, of(20), of(90)), match, ambiguous, 30, 50, 500L);
    }

    public void testHybridFoldMatchPlusAmbiguousEquals() {
        SplitStats match = buildSplitStatsWithMinMax("age", 42, 42, 100L, 0L);
        SplitStats ambiguous = buildSplitStatsWithMinMax("age", 1, 100, 100L, 0L);
        assertHybridFold(equalsOf(AGE, of(42)), match, ambiguous, 42, 42, 100L);
        assertHybridFold(new In(Source.EMPTY, AGE, List.of(of(42), of(99))), match, ambiguous, 42, 42, 100L);
    }

    public void testHybridFoldMatchPlusAmbiguousIsNotNull() {
        SplitStats match = buildSplitStatsWithMinMax("age", 30, 50, 100L, 0L);
        SplitStats ambiguous = buildSplitStatsWithMinMax("age", 30, 50, 100L, 10L);
        assertHybridFold(new IsNotNull(Source.EMPTY, AGE), match, ambiguous, 30, 50, 100L);
    }

    public void testAllMatchStillLocalSourceExec() {
        SplitStats a = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats b = buildSplitStatsWithMinMax("age", 60, 80, 200L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), a, b);
        var agg = coveringMinMaxCount(AggregatorMode.INITIAL, ext, greaterThanOf(AGE, of(20)));
        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(30, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(80, as(page.getBlock(2), IntBlock.class).getInt(0));
        assertEquals(700L, as(page.getBlock(4), LongBlock.class).getLong(0));
    }

    public void testUnsetValueCountOnCoveringSplitIsAmbiguous() {
        SplitStats coveringNoValueCount = buildSplitStatsWithMinMaxNoValueCount("age", 30, 50, 500L, 0L);
        SplitStats match = buildSplitStatsWithMinMax("age", 60, 80, 200L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), coveringNoValueCount, match);
        var agg = coveringMinMaxCount(AggregatorMode.INITIAL, ext, greaterThanOf(AGE, of(20)));
        PhysicalPlan result = applyRule(agg);
        AggregateExec remaining = as(result, AggregateExec.class);
        ExternalSourceExec source = ExternalSourceAggregatePushdown.findExternalSource(remaining.child());
        assertEquals(1, source.splits().size());
        assertEquals(500L, source.splits().getFirst().splitStats().rowCount());
        Page page = source.matchInitialPage().get();
        assertEquals(60, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(80, as(page.getBlock(2), IntBlock.class).getInt(0));
        assertEquals(200L, as(page.getBlock(4), LongBlock.class).getLong(0));
    }

    public void testNullCountOnOtherwiseCoveringSplitIsNotMatch() {
        SplitStats nullableCovering = buildSplitStatsWithMinMax("age", 30, 80, 500L, 10L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), nullableCovering);
        var agg = coveringMinMaxCount(AggregatorMode.INITIAL, ext, greaterThanOf(AGE, of(20)));
        PhysicalPlan result = applyRule(agg);
        as(result, AggregateExec.class);
        assertNull(matchInitialPage(result));
        assertEquals(1, remainingSplits(result).size());
    }

    public void testMixedPlusCountWhereDoesNotAttachMatchPage() {
        SplitStats match = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats ambiguous = buildSplitStatsWithMinMax("age", 10, 80, 500L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), match, ambiguous);
        var agg = aggregateExec(
            AggregatorMode.INITIAL,
            new FilterExec(Source.EMPTY, ext, greaterThanOf(AGE, of(20))),
            countStarWhere(greaterThanOf(AGE, of(0)))
        );
        PhysicalPlan result = applyRule(agg);
        as(result, AggregateExec.class);
        assertNull(matchInitialPage(result));
        assertEquals(2, remainingSplits(result).size());
    }

    public void testCoalescedMatchAndMissBesideTopLevelMatchStillFolds() {
        SplitStats matchChild = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats missChild = buildSplitStatsWithMinMax("age", 1, 15, 200L, 0L);
        SplitStats topMatch = buildSplitStatsWithMinMax("age", 60, 80, 100L, 0L);
        ExternalSourceExec ext = externalSourceWithSplitList(
            new CoalescedSplit("parquet", List.of(fileSplit(0, matchChild), fileSplit(1, missChild))),
            fileSplit(2, topMatch)
        );
        var agg = coveringMinMaxCount(AggregatorMode.INITIAL, ext, greaterThanOf(AGE, of(20)));
        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(30, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(80, as(page.getBlock(2), IntBlock.class).getInt(0));
        assertEquals(600L, as(page.getBlock(4), LongBlock.class).getLong(0));
    }

    public void testCoalescedMatchPlusAmbiguousDoesNotFoldMatchChild() {
        SplitStats matchChild = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats ambChild = buildSplitStatsWithMinMax("age", 10, 80, 200L, 0L);
        SplitStats topMatch = buildSplitStatsWithMinMax("age", 60, 80, 100L, 0L);
        CoalescedSplit glue = new CoalescedSplit("parquet", List.of(fileSplit(0, matchChild), fileSplit(1, ambChild)));
        ExternalSourceExec ext = externalSourceWithSplitList(glue, fileSplit(2, topMatch));
        var agg = coveringMinMaxCount(AggregatorMode.INITIAL, ext, greaterThanOf(AGE, of(20)));
        PhysicalPlan result = applyRule(agg);
        ExternalSourceExec source = ExternalSourceAggregatePushdown.findExternalSource(((AggregateExec) result).child());
        assertEquals(List.of(glue), source.splits());
        Page page = source.matchInitialPage().get();
        assertEquals(60, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(80, as(page.getBlock(2), IntBlock.class).getInt(0));
        assertEquals(100L, as(page.getBlock(4), LongBlock.class).getLong(0));
    }

    public void testCoalescedConstantInValuesBesideTopLevelMatchStillFolds() {
        SplitStats fortyTwo = buildSplitStatsWithMinMax("age", 42, 42, 100L, 0L);
        SplitStats ninetyNine = buildSplitStatsWithMinMax("age", 99, 99, 50L, 0L);
        SplitStats topMatch = buildSplitStatsWithMinMax("age", 42, 42, 10L, 0L);
        ExternalSourceExec ext = externalSourceWithSplitList(
            new CoalescedSplit("parquet", List.of(fileSplit(0, fortyTwo), fileSplit(1, ninetyNine))),
            fileSplit(2, topMatch)
        );
        var agg = coveringMinMaxCount(AggregatorMode.INITIAL, ext, new In(Source.EMPTY, AGE, List.of(of(42), of(99))));
        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(42, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(99, as(page.getBlock(2), IntBlock.class).getInt(0));
        assertEquals(160L, as(page.getBlock(4), LongBlock.class).getLong(0));
    }

    public void testHybridMatchPageSurvivesInfoRebuildAndWithAttributes() {
        SplitStats match = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats ambiguous = buildSplitStatsWithMinMax("age", 10, 80, 500L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), match, ambiguous);
        var agg = coveringMinMaxCount(AggregatorMode.INITIAL, ext, greaterThanOf(AGE, of(20)));
        PhysicalPlan result = applyRule(agg);
        ExternalSourceExec source = ExternalSourceAggregatePushdown.findExternalSource(((AggregateExec) result).child());
        LocalSupplier page = source.matchInitialPage();
        assertNotNull(page);

        ExternalSourceExec viaAttrs = source.withAttributes(source.output());
        assertEquals(page, viaAttrs.matchInitialPage());

        ExternalSourceExec viaInfo = (ExternalSourceExec) source.transformPropertiesOnly(
            String.class,
            p -> source.sourcePath().equals(p) ? p + "/rebuilt" : p
        );
        assertEquals(page, viaInfo.matchInitialPage());
        assertEquals(source.sourcePath() + "/rebuilt", viaInfo.sourcePath());
        assertEquals(source.splits().size(), viaInfo.splits().size());
    }

    public void testSingleModeMixedDoesNotHybridFold() {
        SplitStats match = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats ambiguous = buildSplitStatsWithMinMax("age", 10, 80, 500L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), match, ambiguous);
        var agg = coveringMinMaxCount(AggregatorMode.SINGLE, ext, greaterThanOf(AGE, of(20)));
        PhysicalPlan result = applyRule(agg);
        as(result, AggregateExec.class);
        assertNull(matchInitialPage(result));
        assertEquals(2, remainingSplits(result).size());
    }

    public void testEqualsAndInFoldWhenEverySplitIsConstantMatch() {
        SplitStats a = buildSplitStatsWithMinMax("age", 42, 42, 100L, 0L);
        SplitStats b = buildSplitStatsWithMinMax("age", 42, 42, 50L, 0L);
        assertMinMaxCountFolded(equalsOf(AGE, of(42)), a, b, 42, 42, 150L);
        assertMinMaxCountFolded(new In(Source.EMPTY, AGE, List.of(of(42), of(99))), a, b, 42, 42, 150L);
    }

    public void testIsNotNullFoldsWhenEverySplitHasZeroNulls() {
        SplitStats a = buildSplitStatsWithMinMax("age", 30, 50, 100L, 0L);
        SplitStats b = buildSplitStatsWithMinMax("age", 60, 80, 50L, 0L);
        assertMinMaxCountFolded(new IsNotNull(Source.EMPTY, AGE), a, b, 30, 80, 150L);
    }

    public void testCountFoldsThroughMixedRecheckWithRewrittenPushedBound() {
        // #1950 headline: FilterExec keeps mixed i < 5.5; pushed side is rewritten i <= 5.
        // Classifier rewrites the FilterExec condition — MATCH only via conversion.
        SplitStats inRange = buildSplitStatsWithMinMax("age", 1L, 5L, 100L, 0L);
        Expression mixedFilter = new LessThan(Source.EMPTY, AGE, new Literal(Source.EMPTY, 5.5, DataType.DOUBLE), null);
        // Production push stores rewrite(mixed); gate requires that ∈ rewrite(FilterExec).
        Expression rewrittenPushed = PushdownLiteralConversion.rewrite(mixedFilter);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), inRange).withPushedFilterAndExpressions(
            "opaque-mixed-recheck",
            List.of(rewrittenPushed)
        );
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, mixedFilter), countStarAlias());

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(100L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testCountFoldsMissThroughMixedRecheckWithRewrittenPushedBound() {
        // Same mixed shape; split stats lie entirely above the converted bound → MISS → COUNT(*) = 0.
        SplitStats outOfRange = buildSplitStatsWithMinMax("age", 10L, 20L, 100L, 0L);
        Expression mixedFilter = new LessThan(Source.EMPTY, AGE, new Literal(Source.EMPTY, 5.5, DataType.DOUBLE), null);
        Expression rewrittenPushed = PushdownLiteralConversion.rewrite(mixedFilter);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), outOfRange).withPushedFilterAndExpressions(
            "opaque-mixed-recheck-miss",
            List.of(rewrittenPushed)
        );
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, mixedFilter), countStarAlias());

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(0L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testCountDoesNotFoldWhenPushedNotCoveredByFilterExec() {
        // RECHECK alone is not enough: pushed must appear in rewrite(FilterExec). A lying push that
        // omits a RECHECK conjunct from the remainder must not fold.
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        Expression filterCondition = greaterThanOf(AGE, of(20));
        Expression otherRecheckPushed = new IsNotNull(Source.EMPTY, AGE);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1).withPushedFilterAndExpressions(
            "opaque-uncovered-recheck",
            List.of(otherRecheckPushed)
        );
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, filterCondition), countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testCountDoesNotFoldWhenYesPushedAlongsideFilter() {
        // YES (LIKE) is dropped from FilterExec; classifying remainder alone would overcount.
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        Expression ageFilter = greaterThanOf(AGE, of(20));
        Expression like = new WildcardLike(Source.EMPTY, referenceAttribute("x", DataType.KEYWORD), new WildcardPattern("A*"), false);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1).withPushedFilterAndExpressions(
            "opaque-yes-recheck",
            List.of(like, ageFilter)
        );
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, ageFilter), countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testCountDoesNotFoldWhenPushedExpressionIsNo() {
        // Fail-closed: a pushed expression the stub marks NO must not fold even when FilterExec remains.
        // Abs is unambiguously NO here; IsNull would be RECHECK on real Parquet, so it is a bad NO stand-in.
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        Expression ageFilter = greaterThanOf(AGE, of(20));
        Expression notPushable = new Abs(Source.EMPTY, AGE);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1).withPushedFilterAndExpressions(
            "opaque-no",
            List.of(notPushable)
        );
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, ageFilter), countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testCountDoesNotFoldWhenPushedWithoutFilterExec() {
        // filterCondition == null with a pushed LIKE on a column without stats: LIKE is YES, so
        // SplitFilterClassifier classifies it (no bail on filterCondition == null), sees no stats for
        // "x", and declines folding as AMBIGUOUS.
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        Expression like = new WildcardLike(Source.EMPTY, referenceAttribute("x", DataType.KEYWORD), new WildcardPattern("A*"), false);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1).withPushedFilterAndExpressions("opaque-like", List.of(like));
        var agg = aggregateExec(ext, countStarAlias());

        as(applyRule(agg), AggregateExec.class);
    }

    public void testPureYesScalarComparisonFoldsMatchMissAndAmbiguous() {
        // Pure YES push (filterCondition == null): age > 20 pushed and dropped from FilterExec.
        // split1 [30..50] -> MATCH (500), split2 [0..10] -> MISS (0). Also verify when age is pruned
        // from ExternalSourceExec.output().
        SplitStats matchSplit = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        SplitStats missSplit = buildSplitStatsWithMinMax("age", 0L, 10L, 200L, 0L);
        Expression ageGt20 = greaterThanOf(AGE, of(20));

        ExternalSourceExec ext = new ExternalSourceExec(
            Source.EMPTY,
            "file:///test.parquet",
            "parquet",
            List.of(),
            Map.of(),
            Map.of(),
            null,
            null
        ).withSplits(List.of(fileSplit(0, matchSplit), fileSplit(1, missSplit)))
            .withPushedFilterAndExpressions("opaque-yes", List.of(ageGt20));

        LocalSourceExec local = as(applyRule(aggregateExec(ext, countStarAlias())), LocalSourceExec.class);
        assertEquals(500L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));

        // All MISS splits -> folds to 0.
        ExternalSourceExec missOnly = externalSourceWithSplits(Map.of(), missSplit).withPushedFilterAndExpressions(
            "opaque-yes-miss",
            List.of(ageGt20)
        );
        LocalSourceExec missLocal = as(applyRule(aggregateExec(missOnly, countStarAlias())), LocalSourceExec.class);
        assertEquals(0L, as(missLocal.supplier().get().getBlock(0), LongBlock.class).getLong(0));

        // AMBIGUOUS split [10..30] does not fold.
        SplitStats ambigSplit = buildSplitStatsWithMinMax("age", 10L, 30L, 100L, 0L);
        ExternalSourceExec ambigOnly = externalSourceWithSplits(Map.of(), ambigSplit).withPushedFilterAndExpressions(
            "opaque-yes-ambig",
            List.of(ageGt20)
        );
        as(applyRule(aggregateExec(ambigOnly, countStarAlias())), AggregateExec.class);
    }

    public void testPureYesHybridInitialMatchAndAmbiguousSplits() {
        SplitStats matchSplit = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        SplitStats ambigSplit = buildSplitStatsWithMinMax("age", 10L, 30L, 100L, 0L);
        Expression ageGt20 = greaterThanOf(AGE, of(20));
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), matchSplit, ambigSplit).withPushedFilterAndExpressions(
            "opaque-yes-hybrid",
            List.of(ageGt20)
        );

        AggregateExec result = as(applyRule(aggregateExec(AggregatorMode.INITIAL, ext, countStarAlias())), AggregateExec.class);
        ExternalSourceExec rewritten = as(result.child(), ExternalSourceExec.class);
        assertEquals(1, rewritten.splits().size());
        assertNotNull(rewritten.matchInitialPage());
        assertEquals(500L, as(rewritten.matchInitialPage().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testMixedYesAndRecheckFoldsAndRespectsBothConjuncts() {
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        Expression ageYes = greaterThanOf(AGE, of(20));
        Expression ageRecheck = new IsNotNull(Source.EMPTY, AGE);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1).withPushedFilterAndExpressions(
            "opaque-mixed",
            List.of(ageYes, ageRecheck)
        );
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, ageRecheck), countStarAlias());
        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(500L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));

        // If YES fails (age > 60 on [30..50]), combined filter classifies MISS -> 0 even though RECHECK matches.
        Expression ageGt60 = greaterThanOf(AGE, of(60));
        ExternalSourceExec missExt = externalSourceWithSplits(Map.of(), split1).withPushedFilterAndExpressions(
            "opaque-mixed-miss",
            List.of(ageGt60, ageRecheck)
        );
        LocalSourceExec missLocal = as(
            applyRule(aggregateExec(new FilterExec(Source.EMPTY, missExt, ageRecheck), countStarAlias())),
            LocalSourceExec.class
        );
        assertEquals(0L, as(missLocal.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testRewrittenYesAndCastConjunctDedupeFold() {
        // Mixed age < 100.5 pushed as rewritten age <= 100 (YES), and also retained in FilterExec
        // as castConjunct — deduped via coveredByFilter and folded cleanly.
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        Expression mixed = new LessThan(Source.EMPTY, AGE, new Literal(Source.EMPTY, 100.5d, DataType.DOUBLE), null);
        Expression rewritten = PushdownLiteralConversion.rewrite(mixed);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1).withPushedFilterAndExpressions(
            "opaque-rewritten",
            List.of(rewritten)
        );
        LocalSourceExec local = as(
            applyRule(aggregateExec(new FilterExec(Source.EMPTY, ext, mixed), countStarAlias())),
            LocalSourceExec.class
        );
        assertEquals(500L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testDerivedMvInRangeNotInFilterExecStillBails() {
        SplitStats split1 = buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L);
        Expression ageYes = greaterThanOf(AGE, of(20));
        Expression derivedMv = new MvInRange(Source.EMPTY, AGE, of(10L), of(60L));
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), split1).withPushedFilterAndExpressions(
            "opaque-derived-mv",
            List.of(ageYes, derivedMv)
        );
        var agg = aggregateExec(new FilterExec(Source.EMPTY, ext, ageYes), countStarAlias());
        as(applyRule(agg), AggregateExec.class);
    }

    public void testCountDoesNotFoldOnComputedFilterShadowingSourceColumn() {
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L));
        assertComputedFilterNotFolded(ext, alias("age", new Abs(Source.EMPTY, AGE)));
    }

    private static void assertComputedFilterNotFolded(ExternalSourceExec ext, Alias computedAlias) {
        Alias indirectAlias = alias("indirect", computedAlias.toAttribute());
        EvalExec eval = new EvalExec(Source.EMPTY, ext, List.of(computedAlias, indirectAlias));
        for (Attribute target : List.of(computedAlias.toAttribute(), indirectAlias.toAttribute())) {
            for (Expression condition : List.of(new IsNull(Source.EMPTY, target), new IsNotNull(Source.EMPTY, target))) {
                for (AggregatorMode mode : List.of(AggregatorMode.SINGLE, AggregatorMode.INITIAL)) {
                    var agg = aggregateExec(mode, new FilterExec(Source.EMPTY, eval, condition), countStarAlias());
                    assertSame(agg, applyRule(agg));
                }
            }
        }
    }

    public void testCountPushedThroughAliasedDataColumnFilter() {
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), buildSplitStatsWithMinMax("age", 30L, 50L, 500L, 0L));
        Alias ageAlias = alias("age_years", AGE);
        Alias indirectAlias = alias("indirect", ageAlias.toAttribute());
        EvalExec eval = new EvalExec(Source.EMPTY, ext, List.of(ageAlias, indirectAlias));
        for (Attribute target : List.of(ageAlias.toAttribute(), indirectAlias.toAttribute())) {
            var agg = aggregateExec(new FilterExec(Source.EMPTY, eval, new IsNotNull(Source.EMPTY, target)), countStarAlias());
            LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
            assertEquals(500L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
        }
    }

    public void testPartitionEqualityFoldsCountMinMax() {
        SplitStats first = buildSplitStatsWithMinMax("age", 10, 20, 100L, 0L);
        SplitStats second = buildSplitStatsWithMinMax("age", 30, 40, 50L, 0L);
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, first, Map.of("date", "2026-12-01")),
            partitionedSplit(1, second, Map.of("date", "2026-12-01"))
        );
        LocalSourceExec local = as(applyRule(minMaxCount(ext, dateEquals("2026-12-01"))), LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(10, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(40, as(page.getBlock(1), IntBlock.class).getInt(0));
        assertEquals(150L, as(page.getBlock(2), LongBlock.class).getLong(0));
    }

    public void testPartitionMissDroppedFromFold() {
        SplitStats keep = buildSplitStatsWithMinMax("age", 10, 20, 100L, 0L);
        SplitStats drop = buildSplitStatsWithMinMax("age", 1, 2, 999L, 0L);
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, keep, Map.of("date", "2026-12-01")),
            partitionedSplit(1, drop, Map.of("date", "2026-12-02"))
        );
        LocalSourceExec local = as(applyRule(minMaxCount(ext, dateEquals("2026-12-01"))), LocalSourceExec.class);
        assertEquals(100L, as(local.supplier().get().getBlock(2), LongBlock.class).getLong(0));
    }

    public void testPartitionAllMissFoldsZero() {
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, buildSplitStatsWithMinMax("age", 10, 20, 100L, 0L), Map.of("date", "2026-12-02"))
        );
        LocalSourceExec local = as(applyRule(countOnly(ext, dateEquals("2026-12-01"))), LocalSourceExec.class);
        assertEquals(0L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testNullPartitionEqualityAndItsNegationAreMiss() {
        Map<String, Object> hiveDefault = new HashMap<>();
        hiveDefault.put("date", null);
        SplitStats rows = buildSplitStatsWithMinMax("age", 10, 20, 40L, 0L);
        for (Expression filter : List.of(dateEquals("2026-12-01"), new Not(Source.EMPTY, dateEquals("2026-12-01")))) {
            ExternalSourceExec ext = partitionedSource(partitionedSplit(0, rows, hiveDefault));
            LocalSourceExec local = as(applyRule(countOnly(ext, filter)), LocalSourceExec.class);
            assertEquals(filter.toString(), 0L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
        }
    }

    public void testStrippedNullPartitionValueIsStillNull() {
        // A retained layout omits explicit nulls, so the hive default file arrives with an empty map.
        SplitStats rows = buildSplitStatsWithMinMax("age", 10, 20, 40L, 0L);
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, rows, Map.of()),
            partitionedSplit(1, buildSplitStatsWithMinMax("age", 1, 2, 7L, 0L), Map.of("date", "2026-12-01"))
        );
        LocalSourceExec missed = as(applyRule(countOnly(ext, dateEquals("2026-12-01"))), LocalSourceExec.class);
        assertEquals(7L, as(missed.supplier().get().getBlock(0), LongBlock.class).getLong(0));
        LocalSourceExec isNull = as(applyRule(countOnly(ext, new IsNull(Source.EMPTY, DATE))), LocalSourceExec.class);
        assertEquals(40L, as(isNull.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testNullPartitionIsNullFolds() {
        Map<String, Object> hiveDefault = new HashMap<>();
        hiveDefault.put("date", null);
        ExternalSourceExec ext = partitionedSource(partitionedSplit(0, buildSplitStatsWithMinMax("age", 10, 20, 40L, 0L), hiveDefault));
        LocalSourceExec local = as(applyRule(countOnly(ext, new IsNull(Source.EMPTY, DATE))), LocalSourceExec.class);
        assertEquals(40L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testMixedPartitionAndDataFoldsMatchAndScansAmbiguous() {
        SplitStats match = buildSplitStatsWithMinMax("age", 30, 50, 100L, 0L);
        SplitStats ambiguous = buildSplitStatsWithMinMax("age", 10, 80, 40L, 0L);
        SplitStats miss = buildSplitStatsWithMinMax("age", 30, 50, 999L, 0L);
        Expression filter = new And(Source.EMPTY, dateEquals("2026-12-01"), greaterThanOf(AGE, of(20)));
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, match, Map.of("date", "2026-12-01")),
            partitionedSplit(1, ambiguous, Map.of("date", "2026-12-01")),
            partitionedSplit(2, miss, Map.of("date", "2026-12-02"))
        );
        PhysicalPlan result = applyRule(coveringMinMaxCount(AggregatorMode.INITIAL, ext, filter));
        ExternalSourceExec source = ExternalSourceAggregatePushdown.findExternalSource(((AggregateExec) result).child());
        assertEquals(1, source.splits().size());
        assertEquals(40L, source.splits().getFirst().splitStats().rowCount());
        Page page = source.matchInitialPage().get();
        assertEquals(30, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(50, as(page.getBlock(2), IntBlock.class).getInt(0));
        assertEquals(100L, as(page.getBlock(4), LongBlock.class).getLong(0));
    }

    public void testPartitionMissBesideAmbiguousIsNotScanned() {
        SplitStats ambiguous = buildSplitStatsWithMinMax("age", 10, 80, 40L, 0L);
        SplitStats miss = buildSplitStatsWithMinMax("age", 30, 50, 999L, 0L);
        Expression filter = new And(Source.EMPTY, dateEquals("2026-12-01"), greaterThanOf(AGE, of(20)));
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, ambiguous, Map.of("date", "2026-12-01")),
            partitionedSplit(1, miss, Map.of("date", "2026-12-02"))
        );
        PhysicalPlan result = applyRule(coveringCount(ext, filter));
        assertNull(matchInitialPage(result));
        assertEquals(1, remainingSplits(result).size());
        assertEquals(40L, remainingSplits(result).getFirst().splitStats().rowCount());
    }

    public void testSingleModeDropsPartitionMissWithoutFoldingMatch() {
        SplitStats match = buildSplitStatsWithMinMax("age", 30, 50, 100L, 0L);
        SplitStats ambiguous = buildSplitStatsWithMinMax("age", 10, 80, 40L, 0L);
        SplitStats miss = buildSplitStatsWithMinMax("age", 30, 50, 999L, 0L);
        Expression filter = new And(Source.EMPTY, dateEquals("2026-12-01"), greaterThanOf(AGE, of(20)));
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, match, Map.of("date", "2026-12-01")),
            partitionedSplit(1, ambiguous, Map.of("date", "2026-12-01")),
            partitionedSplit(2, miss, Map.of("date", "2026-12-02"))
        );
        PhysicalPlan result = applyRule(coveringMinMaxCount(AggregatorMode.SINGLE, ext, filter));
        assertNull(matchInitialPage(result));
        assertEquals(2, remainingSplits(result).size());
        long rows = 0;
        for (ExternalSplit split : remainingSplits(result)) {
            rows += split.splitStats().rowCount();
        }
        assertEquals(140L, rows);
    }

    public void testUndecidablePartitionFunctionDoesNotFold() {
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, buildSplitStatsWithMinMax("age", 10, 20, 100L, 0L), Map.of("date", "2026-12-01"))
        );
        Expression filter = equalsOf(new ToLower(Source.EMPTY, DATE, TEST_CFG), Literal.keyword(Source.EMPTY, "2026-12-01"));
        AggregateExec agg = countOnly(ext, filter);
        assertSame(agg, applyRule(agg));
    }

    /** The partition fold only builds INITIAL pages; SINGLE (never planned over an external source) stays on the scan. */
    public void testMinOfPartitionColumnInSingleModeDoesNotFold() {
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, buildSplitStatsWithMinMax("age", 10, 20, 100L, 0L), Map.of("date", "2026-12-01"))
        );
        AggregateExec agg = aggregateExec(
            AggregatorMode.SINGLE,
            new FilterExec(Source.EMPTY, ext, dateEquals("2026-12-01")),
            alias("mn", new Min(Source.EMPTY, DATE))
        );
        assertSame(agg, applyRule(agg));
    }

    public void testPartitionMissAndDoesNotNeedStats() {
        SplitStats keep = buildSplitStatsWithMinMax("age", 10, 20, 15L, 0L);
        Expression filter = new And(Source.EMPTY, dateEquals("2026-12-01"), greaterThanOf(AGE, of(0)));
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, null, Map.of("date", "2026-12-02")),
            partitionedSplit(1, keep, Map.of("date", "2026-12-01"))
        );
        LocalSourceExec local = as(applyRule(countOnly(ext, filter)), LocalSourceExec.class);
        assertEquals(15L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testPartitionAllMissMinMaxFoldsNull() {
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, buildSplitStatsWithMinMax("age", 10, 20, 100L, 0L), Map.of("date", "2026-12-02"))
        );
        LocalSourceExec local = as(applyRule(minMaxCount(ext, dateEquals("2026-12-01"))), LocalSourceExec.class);
        Page page = local.supplier().get();
        assertTrue(page.getBlock(0).areAllValuesNull());
        assertTrue(page.getBlock(1).areAllValuesNull());
        assertEquals(0L, as(page.getBlock(2), LongBlock.class).getLong(0));
    }

    public void testPartitionMatchWithoutStatsScansOnlyThatSplit() {
        SplitStats keep = buildSplitStatsWithMinMax("age", 10, 20, 15L, 0L);
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, keep, Map.of("date", "2026-12-01")),
            partitionedSplit(1, null, Map.of("date", "2026-12-01"))
        );
        PhysicalPlan result = applyRule(coveringMinMaxCount(AggregatorMode.INITIAL, ext, dateEquals("2026-12-01")));
        assertNotNull(matchInitialPage(result));
        assertEquals(1, remainingSplits(result).size());
        assertNull(remainingSplits(result).get(0).splitStats());
    }

    public void testDataConjunctBeforePartitionMissDoesNotNeedStats() {
        SplitStats keep = buildSplitStatsWithMinMax("age", 10, 20, 15L, 0L);
        Expression filter = new And(Source.EMPTY, greaterThanOf(AGE, of(0)), dateEquals("2026-12-01"));
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, null, Map.of("date", "2026-12-02")),
            partitionedSplit(1, keep, Map.of("date", "2026-12-01"))
        );
        LocalSourceExec local = as(applyRule(countOnly(ext, filter)), LocalSourceExec.class);
        assertEquals(15L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testMixedMatchWithoutStatsDoesNotAbortSiblings() {
        SplitStats keep = buildSplitStatsWithMinMax("age", 30, 50, 15L, 0L);
        Expression filter = new And(Source.EMPTY, dateEquals("2026-12-01"), greaterThanOf(AGE, of(20)));
        ExternalSourceExec ext = partitionedSource(
            partitionedSplit(0, keep, Map.of("date", "2026-12-01")),
            partitionedSplit(1, null, Map.of("date", "2026-12-01"))
        );
        PhysicalPlan result = applyRule(coveringMinMaxCount(AggregatorMode.INITIAL, ext, filter));
        LocalSupplier supplier = matchInitialPage(result);
        assertNotNull(supplier);
        Page page = supplier.get();
        assertEquals(30, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(15L, as(page.getBlock(4), LongBlock.class).getLong(0));
        assertEquals(1, remainingSplits(result).size());
        assertNull(remainingSplits(result).get(0).splitStats());
    }

    /** An integer bound against a long column stays AMBIGUOUS until the data subtree is rewritten. */
    public void testMixedIntegerBoundOnLongColumnFolds() {
        ReferenceAttribute ts = referenceAttribute("ts", DataType.LONG);
        SplitStats match = buildSplitStatsWithMinMax("ts", 100L, 110L, 2L, 0L);
        Expression filter = new And(Source.EMPTY, dateEquals("2026-12-01"), greaterThanOf(ts, of(50)));
        ExternalSourceExec ext = partitionedSource(List.of(ts), partitionedSplit(0, match, Map.of("date", "2026-12-01")));
        LocalSourceExec local = as(applyRule(countOnly(ext, filter)), LocalSourceExec.class);
        assertEquals(2L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testCoalescedPartitionMissChildIsFoldedAway() {
        ExternalSourceExec ext = partitionedSource(
            new CoalescedSplit(
                "parquet",
                List.of(
                    partitionedSplit(0, buildSplitStatsWithMinMax("age", 10, 20, 15L, 0L), Map.of("date", "2026-12-01")),
                    partitionedSplit(1, buildSplitStatsWithMinMax("age", 10, 20, 99L, 0L), Map.of("date", "2026-12-02"))
                )
            )
        );
        LocalSourceExec local = as(applyRule(countOnly(ext, dateEquals("2026-12-01"))), LocalSourceExec.class);
        assertEquals(15L, as(local.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testCoalescedPartitionAmbiguousChildScansTheGroup() {
        SplitStats matchChild = buildSplitStatsWithMinMax("age", 30, 50, 100L, 0L);
        CoalescedSplit glue = new CoalescedSplit(
            "parquet",
            List.of(
                partitionedSplit(0, matchChild, Map.of("date", "2026-12-01")),
                partitionedSplit(1, buildSplitStatsWithMinMax("age", 10, 80, 40L, 0L), Map.of("date", "2026-12-01"))
            )
        );
        Expression filter = new And(Source.EMPTY, dateEquals("2026-12-01"), greaterThanOf(AGE, of(20)));
        ExternalSourceExec ext = partitionedSource(glue, partitionedSplit(2, matchChild, Map.of("date", "2026-12-02")));
        PhysicalPlan result = applyRule(coveringCount(ext, filter));
        assertNull(matchInitialPage(result));
        assertEquals(List.of(glue), remainingSplits(result));
    }

    public void testSingleModeScansCoalescedMatchChildrenOnly() {
        SplitStats matchChild = buildSplitStatsWithMinMax("age", 30, 50, 100L, 0L);
        FileSplit match = partitionedSplit(0, matchChild, Map.of("date", "2026-12-01"));
        FileSplit ambiguous = partitionedSplit(2, buildSplitStatsWithMinMax("age", 10, 80, 40L, 0L), Map.of("date", "2026-12-01"));
        Expression filter = new And(Source.EMPTY, dateEquals("2026-12-01"), greaterThanOf(AGE, of(20)));
        ExternalSourceExec ext = partitionedSource(
            new CoalescedSplit(
                "parquet",
                List.of(match, partitionedSplit(1, buildSplitStatsWithMinMax("age", 30, 50, 99L, 0L), Map.of("date", "2026-12-02")))
            ),
            ambiguous
        );
        PhysicalPlan result = applyRule(coveringMinMaxCount(AggregatorMode.SINGLE, ext, filter));
        assertNull(matchInitialPage(result));
        assertEquals(List.of(match, ambiguous), remainingSplits(result));
    }

    public void testMvContainsOfNullPartition() {
        Map<String, Object> hiveDefault = new HashMap<>();
        hiveDefault.put("date", null);
        ExternalSourceExec ext = partitionedSource(partitionedSplit(0, buildSplitStatsWithMinMax("age", 10, 20, 40L, 0L), hiveDefault));
        Expression literal = new MvContains(Source.EMPTY, DATE, Literal.keyword(Source.EMPTY, "2026-12-01"));
        LocalSourceExec missed = as(applyRule(countOnly(ext, literal)), LocalSourceExec.class);
        assertEquals(0L, as(missed.supplier().get().getBlock(0), LongBlock.class).getLong(0));

        // mv_contains(null, null) is true, and NOT of that is false. Neither may be folded from "empty set".
        Expression self = new MvContains(Source.EMPTY, DATE, DATE);
        AggregateExec scan = countOnly(ext, self);
        assertSame(scan, applyRule(scan));
        AggregateExec scanNot = countOnly(ext, new Not(Source.EMPTY, self));
        assertSame(scanNot, applyRule(scanNot));
    }

    public void testMvIntersectsOfNullPartition() {
        Map<String, Object> hiveDefault = new HashMap<>();
        hiveDefault.put("date", null);
        ExternalSourceExec ext = partitionedSource(partitionedSplit(0, buildSplitStatsWithMinMax("age", 10, 20, 40L, 0L), hiveDefault));
        // mv_intersects(p, p) is true for the same block, including a null partition. Do not drop the file.
        AggregateExec self = countOnly(ext, new MvIntersects(Source.EMPTY, DATE, DATE));
        assertSame(self, applyRule(self));

        Expression literal = new MvIntersects(Source.EMPTY, DATE, Literal.keyword(Source.EMPTY, "2026-12-01"));
        LocalSourceExec missed = as(applyRule(countOnly(ext, literal)), LocalSourceExec.class);
        assertEquals(0L, as(missed.supplier().get().getBlock(0), LongBlock.class).getLong(0));
    }

    public void testComputedAliasOfSameNameDoesNotUseFooter() {
        // A real minimum would be served by name. ABS(age) is not that column.
        SplitStats partial = buildSplitStatsWithMinMax("age", 5, 9, 10L, 1L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), partial);
        Alias computed = alias("age", new Abs(Source.EMPTY, AGE));
        AggregateExec agg = aggregateExec(
            new EvalExec(Source.EMPTY, ext, List.of(computed)),
            alias("mn", new Min(Source.EMPTY, computed.toAttribute()))
        );
        assertSame(agg, applyRule(agg));

        LocalSourceExec direct = as(applyRule(aggregateExec(ext, alias("mn", new Min(Source.EMPTY, AGE)))), LocalSourceExec.class);
        assertEquals(5, as(direct.supplier().get().getBlock(0), IntBlock.class).getInt(0));

        // All-null footer is SQL null for the physical column only.
        SplitStats allNull = buildSplitStatsWithMinMax("age", null, null, 10L, 10L);
        ExternalSourceExec nullExt = externalSourceWithSplits(Map.of(), allNull);
        Alias computedNull = alias("age", new Abs(Source.EMPTY, AGE));
        AggregateExec nullAgg = aggregateExec(
            new EvalExec(Source.EMPTY, nullExt, List.of(computedNull)),
            alias("mn", new Min(Source.EMPTY, computedNull.toAttribute()))
        );
        assertSame(nullAgg, applyRule(nullAgg));
    }

    public void testPartitionMissOrScansTheUndecidedSplit() {
        SplitStats keep = buildSplitStatsWithMinMax("age", 10, 20, 15L, 0L);
        Expression filter = new Or(Source.EMPTY, dateEquals("2026-12-01"), greaterThanOf(AGE, of(0)));
        FileSplit undecided = partitionedSplit(0, null, Map.of("date", "2026-12-02"));
        ExternalSourceExec ext = partitionedSource(undecided, partitionedSplit(1, keep, Map.of("date", "2026-12-01")));
        PhysicalPlan result = applyRule(coveringCount(ext, filter));
        LocalSupplier supplier = matchInitialPage(result);
        assertNotNull(supplier);
        Page page = supplier.get();
        assertEquals(15L, as(page.getBlock(0), LongBlock.class).getLong(0));
        assertEquals(List.of(undecided), remainingSplits(result));
    }

    // --- helpers ---

    private static void assertCoveringMatchRefusesPerAggFilter(NamedExpression agg) {
        SplitStats a = buildSplitStatsWithMinMax("age", 30, 50, 500L, 0L);
        SplitStats b = buildSplitStatsWithMinMax("age", 60, 80, 200L, 0L);
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), a, b);
        var aggregate = aggregateExec(AggregatorMode.INITIAL, new FilterExec(Source.EMPTY, ext, greaterThanOf(AGE, of(20))), agg);
        PhysicalPlan result = applyRule(aggregate);
        as(result, AggregateExec.class);
        assertNull(matchInitialPage(result));
        assertEquals(2, remainingSplits(result).size());
        assertThat(result, instanceOf(AggregateExec.class));
        assertFalse(result instanceof LocalSourceExec);
    }

    private static void assertHybridFold(
        Expression filter,
        SplitStats match,
        SplitStats ambiguous,
        int expectedMin,
        int expectedMax,
        long expectedCount
    ) {
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), match, ambiguous);
        var agg = coveringMinMaxCount(AggregatorMode.INITIAL, ext, filter);
        PhysicalPlan result = applyRule(agg);
        assertThat(result, instanceOf(AggregateExec.class));
        assertFalse(result instanceof LocalSourceExec);
        ExternalSourceExec source = ExternalSourceAggregatePushdown.findExternalSource(((AggregateExec) result).child());
        assertNotNull(source);
        assertEquals(1, source.splits().size());
        assertEquals(ambiguous.rowCount(), source.splits().getFirst().splitStats().rowCount());
        Page page = source.matchInitialPage().get();
        assertEquals(expectedMin, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertTrue(as(page.getBlock(1), BooleanBlock.class).getBoolean(0));
        assertEquals(expectedMax, as(page.getBlock(2), IntBlock.class).getInt(0));
        assertTrue(as(page.getBlock(3), BooleanBlock.class).getBoolean(0));
        assertEquals(expectedCount, as(page.getBlock(4), LongBlock.class).getLong(0));
        assertTrue(as(page.getBlock(5), BooleanBlock.class).getBoolean(0));
    }

    private static AggregateExec coveringCount(ExternalSourceExec ext, Expression filter) {
        return aggregateExec(AggregatorMode.INITIAL, new FilterExec(Source.EMPTY, ext, filter), countStarAlias());
    }

    private static AggregateExec coveringMinMaxCount(AggregatorMode mode, ExternalSourceExec ext, Expression filter) {
        return aggregateExec(
            mode,
            new FilterExec(Source.EMPTY, ext, filter),
            alias("mn", new Min(Source.EMPTY, AGE)),
            alias("mx", new Max(Source.EMPTY, AGE)),
            countStarAlias()
        );
    }

    private static Alias countStarWhere(Expression filter) {
        return alias("c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")).withFilter(filter));
    }

    private static LocalSupplier matchInitialPage(PhysicalPlan plan) {
        if (plan instanceof AggregateExec agg) {
            ExternalSourceExec source = ExternalSourceAggregatePushdown.findExternalSource(agg.child());
            return source == null ? null : source.matchInitialPage();
        }
        return null;
    }

    private static List<ExternalSplit> remainingSplits(PhysicalPlan plan) {
        if (plan instanceof AggregateExec agg) {
            ExternalSourceExec source = ExternalSourceAggregatePushdown.findExternalSource(agg.child());
            return source == null ? List.of() : source.splits();
        }
        return List.of();
    }

    private static void assertMinMaxCountFolded(
        Expression filter,
        SplitStats first,
        SplitStats second,
        int expectedMin,
        int expectedMax,
        long expectedCount
    ) {
        ExternalSourceExec ext = externalSourceWithSplits(Map.of(), first, second);
        var agg = aggregateExec(
            new FilterExec(Source.EMPTY, ext, filter),
            alias("mn", new Min(Source.EMPTY, AGE)),
            alias("mx", new Max(Source.EMPTY, AGE)),
            countStarAlias()
        );
        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        Page page = local.supplier().get();
        assertEquals(expectedMin, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(expectedMax, as(page.getBlock(1), IntBlock.class).getInt(0));
        assertEquals(expectedCount, as(page.getBlock(2), LongBlock.class).getLong(0));
    }

    public void testPartitionMinMaxUsesTypedOrderAndSkipsEmptyFiles() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        FileSplit two = partitionSplit(0, Map.of("month", 2), rowCount(3));
        FileSplit ten = partitionSplit(1, Map.of("month", 10), rowCount(1));
        FileSplit empty = partitionSplit(2, Map.of("month", 7), rowCount(0));
        Alias min = alias("mn", new Min(Source.EMPTY, month));
        Alias max = alias("mx", new Max(Source.EMPTY, month));
        var agg = partitionAggregate(partitionSource(List.of("month"), List.of(month), two, ten, empty), List.of(), min, max);

        Page page = as(applyRule(agg), LocalSourceExec.class).supplier().peek();
        assertEquals(2, finalizeScalar(min.child(), slice(page, 0, 2)));
        assertEquals(10, finalizeScalar(max.child(), slice(page, 2, 2)));
    }

    public void testPartitionKeywordMinUsesUtf8OrderAndSkipsEmptyFiles() {
        ReferenceAttribute dt = referenceAttribute("dt", DataType.KEYWORD);
        // U+F000 encodes to EF.., the emoji to F0... String.compareTo orders the surrogate pair first.
        String earlier = "\uF000";
        String later = "\uD83D\uDE00";
        FileSplit first = partitionSplit(0, Map.of("dt", earlier), rowCount(1));
        FileSplit second = partitionSplit(1, Map.of("dt", later), rowCount(1));
        FileSplit empty = partitionSplit(2, Map.of("dt", "2024-07-01"), rowCount(0));
        Alias min = alias("mn", new Min(Source.EMPTY, dt));
        Alias max = alias("mx", new Max(Source.EMPTY, dt));
        var agg = partitionAggregate(partitionSource(List.of("dt"), List.of(dt), first, second, empty), List.of(), min, max);

        Page page = as(applyRule(agg), LocalSourceExec.class).supplier().peek();
        assertEquals(earlier, finalizeScalar(min.child(), slice(page, 0, 2)));
        assertEquals(later, finalizeScalar(max.child(), slice(page, 2, 2)));
    }

    public void testPartitionCountDistinctSkipsNullsAndMergesAcrossPages() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        Map<String, Object> nullMonth = new HashMap<>();
        nullMonth.put("month", null);
        FileSplit two = partitionSplit(0, Map.of("month", 2), rowCount(3));
        FileSplit twoAgain = partitionSplit(1, Map.of("month", 2), rowCount(1));
        FileSplit ten = partitionSplit(2, Map.of("month", 10), rowCount(1));
        FileSplit absent = partitionSplit(3, nullMonth, rowCount(4));
        FileSplit emptyOnly = partitionSplit(4, Map.of("month", 7), rowCount(0));
        Alias distinct = alias("d", new CountDistinct(Source.EMPTY, month, null));
        var agg = partitionAggregate(
            partitionSource(List.of("month"), List.of(month), two, twoAgain, ten, absent, emptyOnly),
            List.of(),
            distinct
        );

        Page page = as(applyRule(agg), LocalSourceExec.class).supplier().peek();
        assertEquals(2L, finalizeScalar(distinct.child(), page));

        // Two nodes that both saw month=2 must merge to 1. An exact long would sum to 2.
        Page left = as(
            applyRule(partitionAggregate(partitionSource(List.of("month"), List.of(month), two), List.of(), distinct)),
            LocalSourceExec.class
        ).supplier().peek();
        Page right = as(
            applyRule(partitionAggregate(partitionSource(List.of("month"), List.of(month), twoAgain), List.of(), distinct)),
            LocalSourceExec.class
        ).supplier().peek();
        BlockFactory factory = PlannerUtils.NON_BREAKING_BLOCK_FACTORY;
        DriverContext ctx = new DriverContext(factory.bigArrays(), factory, null);
        try (AggregatorFunction fn = intermediateAggregator(distinct.child(), ctx)) {
            fn.addIntermediateInput(left);
            fn.addIntermediateInput(right);
            Block[] out = new Block[1];
            fn.evaluateFinal(out, 0, ctx);
            try (Block block = out[0]) {
                assertEquals(1L, as(block, LongBlock.class).getLong(0));
            }
        }
    }

    public void testPartitionBooleanCountDistinctSkipsNull() {
        ReferenceAttribute flag = referenceAttribute("flag", DataType.BOOLEAN);
        Map<String, Object> nullFlag = new HashMap<>();
        nullFlag.put("flag", null);
        Alias distinct = alias("d", new CountDistinct(Source.EMPTY, flag, null));
        var agg = partitionAggregate(
            partitionSource(
                List.of("flag"),
                List.of(flag),
                partitionSplit(0, Map.of("flag", true), rowCount(1)),
                partitionSplit(1, Map.of("flag", false), rowCount(1)),
                partitionSplit(2, nullFlag, rowCount(2))
            ),
            List.of(),
            distinct
        );

        Page page = as(applyRule(agg), LocalSourceExec.class).supplier().peek();
        assertEquals(2L, finalizeScalar(distinct.child(), page));
    }

    public void testCountByPartitionSumsRowGroupsAndKeepsNullGroup() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        ReferenceAttribute service = referenceAttribute("service", DataType.KEYWORD);
        Map<String, Object> nullMonth = new HashMap<>();
        nullMonth.put("month", null);
        nullMonth.put("service", "api");
        var agg = partitionAggregate(
            partitionSource(
                List.of("month", "service"),
                List.of(month, service),
                partitionSplit(0, Map.of("month", 2, "service", "api"), rowCount(3)),
                partitionSplit(1, Map.of("month", 2, "service", "api"), rowCount(2)),
                partitionSplit(2, Map.of("month", 10, "service", "batch"), rowCount(4)),
                partitionSplit(3, nullMonth, rowCount(4)),
                partitionSplit(4, Map.of("month", 7, "service", "gone"), rowCount(0))
            ),
            List.of(month, service),
            countStarAlias()
        );

        Page page = as(applyRule(agg), LocalSourceExec.class).supplier().peek();
        assertEquals(3, page.getPositionCount());
        Map<String, Long> counts = new HashMap<>();
        IntBlock months = as(page.getBlock(0), IntBlock.class);
        BytesRefBlock services = as(page.getBlock(1), BytesRefBlock.class);
        LongBlock totals = as(page.getBlock(2), LongBlock.class);
        for (int i = 0; i < page.getPositionCount(); i++) {
            String key = (months.isNull(i) ? "null" : Integer.toString(months.getInt(i)))
                + "/"
                + services.getBytesRef(services.getFirstValueIndex(i), new BytesRef()).utf8ToString();
            counts.put(key, totals.getLong(i));
            assertTrue(as(page.getBlock(3), BooleanBlock.class).getBoolean(i));
        }
        assertEquals(Map.of("2/api", 5L, "10/batch", 4L, "null/api", 4L), counts);
    }

    public void testCountByPartitionDistinguishesSignedZero() {
        ReferenceAttribute value = referenceAttribute("value", DataType.DOUBLE);
        var agg = partitionAggregate(
            partitionSource(
                List.of("value"),
                List.of(value),
                partitionSplit(0, Map.of("value", -0.0d), rowCount(1)),
                partitionSplit(1, Map.of("value", 0.0d), rowCount(2))
            ),
            List.of(value),
            countStarAlias()
        );

        Page page = as(applyRule(agg), LocalSourceExec.class).supplier().peek();
        assertEquals(2, page.getPositionCount());
        DoubleBlock keys = as(page.getBlock(0), DoubleBlock.class);
        assertNotEquals(Double.doubleToLongBits(keys.getDouble(0)), Double.doubleToLongBits(keys.getDouble(1)));
    }

    public void testPartitionAggregateBailsOnMissingRowCountWrongTypeAndCountOfColumn() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        ExternalSourceExec source = partitionSource(List.of("month"), List.of(month), partitionSplit(0, Map.of("month", 2), rowCount(1)));
        as(applyRule(partitionAggregate(source, List.of(), alias("c", new Count(Source.EMPTY, month)))), AggregateExec.class);

        ExternalSourceExec untyped = partitionSource(
            List.of("month"),
            List.of(month),
            partitionSplit(0, Map.of("month", "2"), rowCount(1))
        );
        as(applyRule(partitionAggregate(untyped, List.of(), alias("mn", new Min(Source.EMPTY, month)))), AggregateExec.class);

        ExternalSourceExec missing = partitionSource(List.of("month"), List.of(month), partitionSplit(0, Map.of("month", 2), null));
        as(applyRule(partitionAggregate(missing, List.of(), alias("mn", new Min(Source.EMPTY, month)))), AggregateExec.class);

        ExternalSourceExec noSplits = new ExternalSourceExec(
            Source.EMPTY,
            "file:///test.parquet",
            "parquet",
            List.of(month),
            Map.of(),
            Map.of(SourceStatisticsSerializer.PARTITION_COLUMNS_KEY, List.of("month")),
            null,
            null
        );
        as(applyRule(partitionAggregate(noSplits, List.of(), alias("mn", new Min(Source.EMPTY, month)))), AggregateExec.class);

        long overflow = Long.MAX_VALUE;
        ExternalSourceExec huge = partitionSource(
            List.of("month"),
            List.of(month),
            partitionSplit(0, Map.of("month", 2), rowCount(overflow)),
            partitionSplit(1, Map.of("month", 2), rowCount(overflow))
        );
        as(applyRule(partitionAggregate(huge, List.of(month), countStarAlias())), AggregateExec.class);
    }

    public void testPartitionAggregateIgnoresShadowedNameAndFoldsIdentityAlias() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        ReferenceAttribute shadow = referenceAttribute("month", DataType.INTEGER);
        ExternalSourceExec source = partitionSource(
            List.of("month"),
            List.of(month),
            partitionSplit(0, Map.of("month", 2), rowCount(1)),
            partitionSplit(1, Map.of("month", 10), rowCount(1))
        );
        as(applyRule(partitionAggregate(source, List.of(), alias("mn", new Min(Source.EMPTY, shadow)))), AggregateExec.class);

        Alias computed = alias("month", new Abs(Source.EMPTY, month));
        EvalExec computedEval = new EvalExec(Source.EMPTY, source, List.of(computed));
        as(
            applyRule(partitionAggregate(computedEval, List.of(), alias("mn", new Min(Source.EMPTY, computed.toAttribute())))),
            AggregateExec.class
        );

        Alias renamed = alias("m", month);
        EvalExec eval = new EvalExec(Source.EMPTY, source, List.of(renamed));
        Alias min = alias("mn", new Min(Source.EMPTY, renamed.toAttribute()));
        Page page = as(applyRule(partitionAggregate(eval, List.of(), min)), LocalSourceExec.class).supplier().peek();
        assertEquals(2, finalizeScalar(min.child(), page));
    }

    public void testCountByPartitionScansAmbiguousAndNotACoalescedChild() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        FileSplit match = partitionSplit(0, Map.of("month", 2), buildSplitStatsWithMinMax("age", 6, 10, 3L, 0L));
        FileSplit ambiguous = partitionSplit(1, Map.of("month", 10), buildSplitStatsWithMinMax("age", 1, 10, 4L, 0L));
        FileSplit top = partitionSplit(2, Map.of("month", 1), buildSplitStatsWithMinMax("age", 8, 9, 5L, 0L));
        CoalescedSplit coalesced = new CoalescedSplit("parquet", List.of(match, ambiguous));
        var agg = partitionAggregate(
            new FilterExec(Source.EMPTY, partitionSource(List.of("month"), List.of(month, AGE), top, coalesced), greaterThanOf(AGE, of(5))),
            List.of(month),
            countStarAlias()
        );

        AggregateExec kept = as(applyRule(agg), AggregateExec.class);
        ExternalSourceExec ext = as(as(kept.child(), FilterExec.class).child(), ExternalSourceExec.class);
        assertEquals(List.of(coalesced), ext.splits());
        Page page = ext.matchInitialPage().peek();
        assertEquals(1, page.getPositionCount());
        assertEquals(1, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(5L, as(page.getBlock(1), LongBlock.class).getLong(0));

        assertSame(kept, applyRule(kept));
    }

    public void testPartitionFilterDropsMissAndNullPartition() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        var agg = partitionAggregate(
            new FilterExec(Source.EMPTY, monthSource(month, rowCount(3), rowCount(5), rowCount(4)), greaterThanOf(month, of(2))),
            List.of(month),
            countStarAlias()
        );

        // A null partition under a comparison is UNKNOWN, which WHERE drops: a miss, not a scan.
        Page page = as(applyRule(agg), LocalSourceExec.class).supplier().peek();
        assertEquals(1, page.getPositionCount());
        assertEquals(10, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(5L, as(page.getBlock(1), LongBlock.class).getLong(0));
    }

    public void testPartitionOrDataFilterFoldsPartitionMatches() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        // month == 2 matches on the path; the other two files depend on age, which only month=10 misses.
        var agg = partitionAggregate(
            new FilterExec(
                Source.EMPTY,
                monthSource(
                    month,
                    buildSplitStatsWithMinMax("age", 1, 2, 3L, 0L),
                    buildSplitStatsWithMinMax("age", 1, 2, 5L, 0L),
                    buildSplitStatsWithMinMax("age", 1, 10, 4L, 0L)
                ),
                new Or(Source.EMPTY, equalsOf(month, of(2)), greaterThanOf(AGE, of(5)))
            ),
            List.of(month),
            countStarAlias()
        );

        AggregateExec kept = as(applyRule(agg), AggregateExec.class);
        ExternalSourceExec ext = as(as(kept.child(), FilterExec.class).child(), ExternalSourceExec.class);
        assertEquals(1, ext.splits().size());
        assertNull(as(ext.splits().get(0), FileSplit.class).partitionValues().get("month"));
        Page page = ext.matchInitialPage().peek();
        assertEquals(1, page.getPositionCount());
        assertEquals(2, as(page.getBlock(0), IntBlock.class).getInt(0));
        assertEquals(3L, as(page.getBlock(1), LongBlock.class).getLong(0));
    }

    public void testPartitionMissIsDroppedWhenNothingFolds() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        SplitStats undecided = buildSplitStatsWithMinMax("age", 1, 10, 4L, 0L);
        var agg = partitionAggregate(
            new FilterExec(
                Source.EMPTY,
                monthSource(month, undecided, undecided, undecided),
                new And(Source.EMPTY, greaterThanOf(month, of(2)), greaterThanOf(AGE, of(5)))
            ),
            List.of(month),
            countStarAlias()
        );

        AggregateExec kept = as(applyRule(agg), AggregateExec.class);
        ExternalSourceExec ext = as(as(kept.child(), FilterExec.class).child(), ExternalSourceExec.class);
        assertEquals(1, ext.splits().size());
        assertEquals(10, as(ext.splits().get(0), FileSplit.class).partitionValues().get("month"));
        assertNull(ext.matchInitialPage());
        assertSame(kept, applyRule(kept));
    }

    public void testPartitionMinWithCountStarFoldsAndDataAggregateDoesNot() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        Alias min = alias("mn", new Min(Source.EMPTY, month));
        ExternalSourceExec source = monthSource(month, rowCount(3), rowCount(5), rowCount(4));

        Page page = as(applyRule(partitionAggregate(source, List.of(), min, countStarAlias())), LocalSourceExec.class).supplier().peek();
        assertEquals(2, finalizeScalar(min.child(), slice(page, 0, 2)));
        assertEquals(12L, as(page.getBlock(2), LongBlock.class).getLong(0));
        assertTrue(as(page.getBlock(3), BooleanBlock.class).getBoolean(0));

        as(applyRule(partitionAggregate(source, List.of(), min, alias("mx", new Max(Source.EMPTY, AGE)))), AggregateExec.class);
    }

    public void testPartitionMinWithCountStarFoldsMatchesAndScansAmbiguous() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        Alias min = alias("mn", new Min(Source.EMPTY, month));
        // month=2 is undecided by age and month=10 matches. The null month has no footer, and misses on the path alone.
        var agg = partitionAggregate(
            new FilterExec(
                Source.EMPTY,
                monthSource(month, buildSplitStatsWithMinMax("age", 1, 10, 4L, 0L), buildSplitStatsWithMinMax("age", 6, 10, 5L, 0L), null),
                new And(Source.EMPTY, greaterThanOf(month, of(1)), greaterThanOf(AGE, of(5)))
            ),
            List.of(),
            min,
            countStarAlias()
        );

        AggregateExec kept = as(applyRule(agg), AggregateExec.class);
        ExternalSourceExec ext = as(as(kept.child(), FilterExec.class).child(), ExternalSourceExec.class);
        assertEquals(1, ext.splits().size());
        assertEquals(2, as(ext.splits().get(0), FileSplit.class).partitionValues().get("month"));
        Page page = ext.matchInitialPage().peek();
        assertEquals(10, finalizeScalar(min.child(), slice(page, 0, 2)));
        assertEquals(5L, as(page.getBlock(2), LongBlock.class).getLong(0));
        assertSame(kept, applyRule(kept));
    }

    /** month=2, month=10 and a null month, in that order. */
    private static ExternalSourceExec monthSource(ReferenceAttribute month, SplitStats two, SplitStats ten, SplitStats absent) {
        Map<String, Object> nullMonth = new HashMap<>();
        nullMonth.put("month", null);
        return partitionSource(
            List.of("month"),
            List.of(month, AGE),
            partitionSplit(0, Map.of("month", 2), two),
            partitionSplit(1, Map.of("month", 10), ten),
            partitionSplit(2, nullMonth, absent)
        );
    }

    public void testUngroupedCountStarStillFoldsWhenPartitionColumnsExist() {
        ReferenceAttribute month = referenceAttribute("month", DataType.INTEGER);
        var agg = aggregateExec(
            partitionSource(
                List.of("month"),
                List.of(month),
                partitionSplit(0, Map.of("month", 2), rowCount(3)),
                partitionSplit(1, Map.of("month", 10), rowCount(1)),
                partitionSplit(2, Map.of("month", 7), rowCount(0))
            ),
            countStarAlias()
        );

        LocalSourceExec local = as(applyRule(agg), LocalSourceExec.class);
        assertEquals(4L, as(local.supplier().peek().getBlock(0), LongBlock.class).getLong(0));
    }

    private static AggregateExec partitionAggregate(PhysicalPlan child, List<Expression> groups, NamedExpression... aggregates) {
        return new AggregateExec(
            Source.EMPTY,
            child,
            groups,
            List.of(aggregates),
            AggregatorMode.INITIAL,
            AbstractPhysicalOperationProviders.intermediateAttributes(List.of(aggregates), groups),
            null
        );
    }

    private static ExternalSourceExec partitionSource(List<String> columns, List<Attribute> attributes, ExternalSplit... splits) {
        Map<String, Object> metadata = new HashMap<>();
        metadata.put(SourceStatisticsSerializer.PARTITION_COLUMNS_KEY, columns);
        return new ExternalSourceExec(Source.EMPTY, "file:///test.parquet", "parquet", attributes, Map.of(), metadata, null, null)
            .withSplits(List.of(splits));
    }

    private static FileSplit partitionSplit(int index, Map<String, Object> partitions, SplitStats stats) {
        StoragePath path = StoragePath.of("file:///split" + index + ".parquet");
        if (stats == null) {
            return new FileSplit("parquet", path, 0, 100, "parquet", Map.of(), partitions, null, null);
        }
        return FileSplit.withSplitStats("parquet", path, 0, 100, "parquet", Map.of(), partitions, null, stats);
    }

    private static SplitStats rowCount(long rows) {
        return new SplitStats.Builder().rowCount(rows).build();
    }

    private static Page slice(Page page, int offset, int length) {
        Block[] blocks = new Block[length];
        for (int i = 0; i < length; i++) {
            blocks[i] = page.getBlock(offset + i);
        }
        return new Page(blocks);
    }

    /** FINAL aggregators are built on the intermediate channels, not the single raw input channel. */
    private static AggregatorFunction intermediateAggregator(Expression function, DriverContext ctx) {
        ToAggregator toAggregator = (ToAggregator) function;
        int width;
        try (AggregatorFunction probe = toAggregator.supplier().aggregator(ctx, List.of(0))) {
            width = probe.intermediateBlockCount();
        }
        List<Integer> channels = new ArrayList<>(width);
        for (int i = 0; i < width; i++) {
            channels.add(i);
        }
        return toAggregator.supplier().aggregator(ctx, channels);
    }

    private static Object finalizeScalar(Expression function, Page intermediate) {
        BlockFactory factory = PlannerUtils.NON_BREAKING_BLOCK_FACTORY;
        DriverContext ctx = new DriverContext(factory.bigArrays(), factory, null);
        try (AggregatorFunction aggregator = intermediateAggregator(function, ctx)) {
            aggregator.addIntermediateInput(intermediate);
            Block[] out = new Block[1];
            aggregator.evaluateFinal(out, 0, ctx);
            try (Block block = out[0]) {
                if (block.isNull(0)) {
                    return null;
                }
                if (block instanceof IntBlock ints) {
                    return ints.getInt(0);
                }
                if (block instanceof LongBlock longs) {
                    return longs.getLong(0);
                }
                if (block instanceof BytesRefBlock bytes) {
                    return bytes.getBytesRef(bytes.getFirstValueIndex(0), new BytesRef()).utf8ToString();
                }
                throw new AssertionError(block.getClass());
            }
        }
    }

    private static ExternalSourceExec externalSourceWithSplitList(ExternalSplit... splits) {
        return new ExternalSourceExec(Source.EMPTY, "file:///test.parquet", "parquet", defaultAttrs(), Map.of(), Map.of(), null, null)
            .withSplits(List.of(splits));
    }

    @SafeVarargs
    @SuppressWarnings("varargs")
    private static ExternalSourceExec externalSourceWithSplits(Map<String, Object> sourceMetadata, SplitStats... perSplitStats) {
        List<ExternalSplit> splits = new ArrayList<>(perSplitStats == null ? 2 : perSplitStats.length);
        if (perSplitStats == null) {
            splits.add(fileSplit(0, null));
            splits.add(fileSplit(1, null));
        } else {
            for (int i = 0; i < perSplitStats.length; i++) {
                splits.add(fileSplit(i, perSplitStats[i]));
            }
        }
        return new ExternalSourceExec(Source.EMPTY, "file:///test.parquet", "parquet", defaultAttrs(), Map.of(), sourceMetadata, null, null)
            .withSplits(splits);
    }

    private static ExternalSourceExec externalSource(Map<String, Object> sourceMetadata) {
        return new ExternalSourceExec(Source.EMPTY, "file:///test.parquet", "parquet", defaultAttrs(), Map.of(), sourceMetadata, null);
    }

    private static ExternalSourceExec externalSourceWithVirtualIndex(ExternalMetadataAttribute index, SplitStats... perSplitStats) {
        List<Attribute> attrs = new ArrayList<>(defaultAttrs());
        attrs.add(index);
        List<ExternalSplit> splits = new ArrayList<>(perSplitStats.length);
        for (int i = 0; i < perSplitStats.length; i++) {
            splits.add(fileSplit(i, perSplitStats[i]));
        }
        return new ExternalSourceExec(Source.EMPTY, "file:///test.parquet", "parquet", attrs, Map.of(), Map.of(), null, null).withSplits(
            splits
        );
    }

    private static List<Attribute> defaultAttrs() {
        return List.of(referenceAttribute("x", DataType.INTEGER), AGE, SCORE, SALARY);
    }

    private static AggregateExec minMaxCount(ExternalSourceExec ext, Expression filter) {
        return aggregateExec(
            new FilterExec(Source.EMPTY, ext, filter),
            alias("mn", new Min(Source.EMPTY, AGE)),
            alias("mx", new Max(Source.EMPTY, AGE)),
            countStarAlias()
        );
    }

    private static AggregateExec countOnly(ExternalSourceExec ext, Expression filter) {
        return aggregateExec(new FilterExec(Source.EMPTY, ext, filter), countStarAlias());
    }

    private static Expression dateEquals(String value) {
        return equalsOf(DATE, Literal.keyword(Source.EMPTY, value));
    }

    private static ExternalSourceExec partitionedSource(ExternalSplit... splits) {
        return partitionedSource(List.of(), splits);
    }

    private static ExternalSourceExec partitionedSource(List<Attribute> extra, ExternalSplit... splits) {
        List<Attribute> attrs = new ArrayList<>(defaultAttrs());
        attrs.add(DATE);
        attrs.addAll(extra);
        return new ExternalSourceExec(
            Source.EMPTY,
            "file:///test.parquet",
            "parquet",
            attrs,
            Map.of(),
            Map.of(SourceStatisticsSerializer.PARTITION_COLUMNS_KEY, List.of("date")),
            null,
            null
        ).withSplits(List.of(splits));
    }

    private static FileSplit partitionedSplit(int index, SplitStats stats, Map<String, Object> partitionValues) {
        StoragePath path = StoragePath.of("file:///split" + (index + 1) + ".parquet");
        if (stats != null) {
            return FileSplit.withSplitStats("parquet", path, 0, 100, "parquet", Map.of(), partitionValues, null, stats);
        }
        return new FileSplit("parquet", path, 0, 100, "parquet", Map.of(), partitionValues, null, null);
    }

    private static FileSplit fileSplit(int index, SplitStats stats) {
        if (stats != null) {
            return FileSplit.withSplitStats(
                "parquet",
                StoragePath.of("file:///split" + (index + 1) + ".parquet"),
                0,
                100,
                "parquet",
                Map.of(),
                Map.of(),
                null,
                stats
            );
        }
        return new FileSplit(
            "parquet",
            StoragePath.of("file:///split" + (index + 1) + ".parquet"),
            0,
            100,
            "parquet",
            Map.of(),
            Map.of(),
            null,
            null
        );
    }

    private static AggregateExec aggregateExec(PhysicalPlan child, NamedExpression... aggregates) {
        return aggregateExec(AggregatorMode.SINGLE, child, aggregates);
    }

    private static AggregateExec aggregateExec(AggregatorMode mode, PhysicalPlan child, NamedExpression... aggregates) {
        List<Attribute> intermediateAttrs = AbstractPhysicalOperationProviders.intermediateAttributes(List.of(aggregates), List.of());
        return new AggregateExec(Source.EMPTY, child, List.of(), List.of(aggregates), mode, intermediateAttrs, null);
    }

    private static EvalExec evalWithSimpleAlias(ExternalSourceExec child, String aliasName, String originalName) {
        return new EvalExec(Source.EMPTY, child, List.of(alias(aliasName, referenceAttribute(originalName, DataType.INTEGER))));
    }

    private static Alias countStarAlias() {
        return alias("c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
    }

    private static ListingContinuation listingContinuation() {
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", "file:///test.parquet"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        return new ListingContinuation(seed, new ListingResume("tok-1", 0, 0));
    }

    private static Alias countFieldAlias(ReferenceAttribute field) {
        return alias("c", new Count(Source.EMPTY, field));
    }

    private static SplitStats buildSplitStatsWithMinMax(String colName, Object min, Object max, long rowCount, long nullCount) {
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(rowCount);
        int col = builder.addColumn(colName);
        builder.nullCount(col, nullCount);
        // Single-valued (one value per non-null row): required for a comparison MATCH after the multivalue guard
        // (SplitFilterClassifier.matchableColumn). These fixtures model plain single-valued columns.
        builder.valueCount(col, rowCount - nullCount);
        builder.min(col, min);
        builder.max(col, max);
        return builder.build();
    }

    private static SplitStats buildSplitStatsWithMinMaxNoValueCount(String colName, Object min, Object max, long rowCount, long nullCount) {
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(rowCount);
        int col = builder.addColumn(colName);
        builder.nullCount(col, nullCount);
        builder.min(col, min);
        builder.max(col, max);
        return builder.build();
    }

    private static SplitStats buildSplitStats(Long rowCount, String colName, Long nullCount, Long sizeBytes) {
        SplitStats.Builder builder = new SplitStats.Builder();
        if (rowCount != null) {
            builder.rowCount(rowCount);
        }
        if (sizeBytes != null) {
            builder.sizeInBytes(sizeBytes);
        }
        if (colName != null && nullCount != null) {
            int col = builder.addColumn(colName);
            builder.nullCount(col, nullCount);
        }
        return builder.build();
    }

    private static Map<String, Object> statsMetadata(Long rowCount, String colName, Long nullCount, Long sizeBytes) {
        Map<String, Object> metadata = new HashMap<>();
        if (rowCount != null) {
            metadata.put(SourceStatisticsSerializer.STATS_ROW_COUNT, rowCount);
        }
        if (sizeBytes != null) {
            metadata.put(SourceStatisticsSerializer.STATS_SIZE_BYTES, sizeBytes);
        }
        if (colName != null && nullCount != null) {
            metadata.put("_stats.columns." + colName + ".null_count", nullCount);
        }
        return metadata;
    }

    private static PhysicalPlan applyRule(AggregateExec agg) {
        // Footer (Parquet) reader: appliesImplicitNullsForAbsentColumn() is true, so the safe-miss guard is inert
        // and these tests exercise the footer pushdown PushStats has always done.
        return new PushStatsToExternalSource().apply(agg, buildContext(buildParquetRegistry()));
    }

    private static PhysicalPlan applyRuleText(AggregateExec agg) {
        return new PushStatsToExternalSource().apply(agg, buildContext(buildTextRegistry()));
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
        // Minimal stub matching Parquet: LIKE-family, direct scalar comparisons (non-UNSIGNED_LONG,
        // non-IP), null-free IN over those types, Not over those, and And thereof are YES;
        // MvInRange, IsNull, IsNotNull, null-bearing IN, Or, Not(And) are RECHECK; everything else NO.
        FilterPushdownSupport filterSupport = new FilterPushdownSupport() {
            @Override
            public PushdownResult pushFilters(List<Expression> filters) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Pushability canPush(Expression expr) {
                if (isYesStub(expr)) {
                    return Pushability.YES;
                }
                if (expr instanceof Not not && isYesStub(not.field())) {
                    return Pushability.YES;
                }
                if (expr instanceof And and && canPush(and.left()) == Pushability.YES && canPush(and.right()) == Pushability.YES) {
                    return Pushability.YES;
                }
                if (expr instanceof EsqlBinaryComparison bc && bc.left() instanceof ReferenceAttribute) {
                    return Pushability.RECHECK;
                }
                // Request-filter ranges become mv_in_range; real Parquet RECHECKs that too.
                if (expr instanceof MvInRange) {
                    return Pushability.RECHECK;
                }
                if (expr instanceof In || expr instanceof IsNull || expr instanceof IsNotNull) {
                    return Pushability.RECHECK;
                }
                return Pushability.NO;
            }

            private boolean isYesStub(Expression expr) {
                if (expr instanceof WildcardLike) {
                    return true;
                }
                if (expr instanceof EsqlBinaryComparison bc
                    && bc.left() instanceof ReferenceAttribute ref
                    && ref.dataType() != DataType.UNSIGNED_LONG
                    && ref.dataType() != DataType.IP) {
                    return true;
                }
                if (expr instanceof In in
                    && in.value() instanceof ReferenceAttribute ref
                    && ref.dataType() != DataType.UNSIGNED_LONG
                    && ref.dataType() != DataType.IP) {
                    return in.list().stream().allMatch(i -> i instanceof Literal l && l.value() != null);
                }
                return false;
            }
        };
        registry.registerLazy(
            "parquet",
            (settings, blockFactory) -> new StubRangeAwareFormatReader(parquetSupport, filterSupport),
            null,
            null
        );
        return registry;
    }

    /**
     * Registry whose "parquet"-named reader carries the real {@link TextAggregatePushdownSupport}, i.e. it
     * declares {@code appliesImplicitNullsForAbsentColumn() == false}. Exercises the text-format partial-harvest
     * safe-miss without standing up a CSV/NDJSON reader; the source-type name stays "parquet" only because
     * {@link #externalSource} hard-codes it — the support is what the rule reads.
     */
    private static FormatReaderRegistry buildTextRegistry() {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        AggregatePushdownSupport textSupport = new TextAggregatePushdownSupport();
        registry.registerLazy("parquet", (settings, blockFactory) -> new StubFormatReader(textSupport, null), null, null);
        return registry;
    }

    private static LocalPhysicalOptimizerContext buildContext(FormatReaderRegistry registry) {
        return new LocalPhysicalOptimizerContext(null, null, null, null, null, new ExternalOptimizerContext(registry, false));
    }

    private static LocalPhysicalOptimizerContext nullRegistryContext() {
        return new LocalPhysicalOptimizerContext(null, null, null, null, null, ExternalOptimizerContext.NONE);
    }

    private static final class StubRangeAwareFormatReader extends StubFormatReader implements RangeAwareFormatReader {
        StubRangeAwareFormatReader(AggregatePushdownSupport support, FilterPushdownSupport filterPushdownSupport) {
            super(support, filterPushdownSupport);
        }

        @Override
        public List<SplitRange> discoverSplitRanges(StorageObject object) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * Minimal FormatReader stub that provides aggregate pushdown support and optional filter pushability.
     */
    private static class StubFormatReader implements NoConfigFormatReader {
        private final AggregatePushdownSupport support;
        private final FilterPushdownSupport filterPushdownSupport;

        StubFormatReader(AggregatePushdownSupport support, FilterPushdownSupport filterPushdownSupport) {
            this.support = support;
            this.filterPushdownSupport = filterPushdownSupport;
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata metadata(
            org.elasticsearch.xpack.esql.datasources.spi.StorageObject object
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public org.elasticsearch.compute.operator.CloseableIterator<org.elasticsearch.compute.data.Page> read(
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
        public FilterPushdownSupport filterPushdownSupport() {
            return filterPushdownSupport;
        }

        @Override
        public void close() {}
    }
}
