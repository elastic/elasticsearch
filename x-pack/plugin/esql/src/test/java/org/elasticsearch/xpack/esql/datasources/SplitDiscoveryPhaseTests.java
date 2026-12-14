/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceFactory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.SplitProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Streaming;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;

public class SplitDiscoveryPhaseTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;

    public void testExternalSourceExecGetsSplitsAttached() {
        FileList fileList = createFileList(3);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");

        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(new FileSplitProvider()));

        PhysicalPlan result = SplitDiscoveryPhase.resolveExternalSplits(exec, factories);

        assertTrue(result instanceof ExternalSourceExec);
        ExternalSourceExec resolved = (ExternalSourceExec) result;
        assertEquals(3, resolved.splits().size());
        for (ExternalSplit split : resolved.splits()) {
            assertTrue(split instanceof FileSplit);
        }
    }

    /**
     * A provider that discovered its own files must have that set reach the plan, even when it produced no splits.
     * The empty-but-not-exhaustively-pruned result falls through to reading the plan's file list as the whole
     * dataset - so if the plan still holds the prefix resolution had, that read is of part of a dataset, and the
     * scanned counts describe the wrong set too.
     */
    public void testANonExhaustiveEmptyResultReadsTheDiscoveredSetNotTheHandedOne() {
        FileList handed = createFileList(1);
        FileList discovered = createFileList(3);
        ExternalSourceExec exec = createExternalSourceExec(handed, "parquet");
        // A non-empty schema map, or dropping withSchemaMap goes unnoticed: Map.of() is what the exec already has.
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> contracts = new HashMap<>();
        for (int file = 0; file < discovered.fileCount(); file++) {
            contracts.put(discovered.path(file), new SchemaReconciliation.FileSchemaInfo(ExternalSchema.EMPTY, null, null));
        }
        SplitProvider discovers = context -> new SplitDiscoveryResult(List.of(), 0, false, 0L, discovered, contracts);

        SplitDiscoveryPhase.Result result = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            Map.of("parquet", testFactory(discovers)),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );

        ExternalSourceExec resolved = (ExternalSourceExec) result.plan();
        assertEquals("the plan carries the set that was planned over", 3, resolved.fileList().fileCount());
        assertEquals("and the fall-through counts that set, not the prefix", 3, result.filesScanned());
        assertEquals("the read contracts travel with it", 3, resolved.schemaMap().size());
    }

    public void testNoExternalSourceUnchanged() {
        PhysicalPlan leaf = createExternalSourceExec(FileList.UNRESOLVED, "parquet");
        LimitExec limit = new LimitExec(SRC, leaf, new Literal(SRC, 10, DataType.INTEGER), null);

        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(new FileSplitProvider()));

        PhysicalPlan result = SplitDiscoveryPhase.resolveExternalSplits(limit, factories);

        assertTrue(result instanceof LimitExec);
        ExternalSourceExec child = (ExternalSourceExec) ((LimitExec) result).child();
        assertTrue(child.splits().isEmpty());
    }

    public void testScanStatsReportedForExternalSource() {
        // createFileList sizes file i as 100*(i+1); three files => 100 + 200 + 300 bytes.
        FileList fileList = createFileList(3);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");

        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(new FileSplitProvider()));

        SplitDiscoveryPhase.Result result = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );

        // Whole-file splits (no format registry), so one split per file and bytes == total file size.
        assertEquals(3, result.filesScanned());
        assertEquals(3, result.splitsScanned());
        assertEquals(600L, result.bytesPlanned());
    }

    /**
     * The fragment path's seed derivation. A {@code Filter} above an {@code ExternalRelation} inside a fragment must be
     * recovered as that relation's pruning seed — without this step there is no pruning at all, because lowering the
     * relation to an {@code ExternalSourceExec} discards the
     * {@code Filter} that stood above it.
     */
    public void testGuardedRelationsCollectsFilterAncestorsInFragment() {
        ExternalRelation relation = externalRelation();
        Expression year = new Equals(SRC, relation.output().get(0), new Literal(SRC, 2025, DataType.INTEGER));
        Expression month = new Equals(SRC, relation.output().get(1), new Literal(SRC, 6, DataType.INTEGER));
        // Two stacked Filters, as PushDownAndCombineFilters may leave them: both must reach the relation.
        LogicalPlan fragment = new Filter(SRC, new Filter(SRC, relation, year), month);

        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(fragment);

        assertEquals(1, guarded.size());
        assertSame(relation, guarded.get(0).relation());
        assertEquals("both Filter ancestors must seed the relation", 2, guarded.get(0).filters().size());
        assertTrue(guarded.get(0).filters().containsAll(List.of(year, month)));
    }

    /** An AND condition is split into its conjuncts, so each can be matched against a partition column on its own. */
    public void testGuardedRelationsSplitsConjunction() {
        ExternalRelation relation = externalRelation();
        Expression year = new Equals(SRC, relation.output().get(0), new Literal(SRC, 2025, DataType.INTEGER));
        Expression month = new Equals(SRC, relation.output().get(1), new Literal(SRC, 6, DataType.INTEGER));
        LogicalPlan fragment = new Filter(SRC, relation, new And(SRC, year, month));

        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(fragment);

        assertEquals(1, guarded.size());
        assertEquals("`a AND b` must arrive as two prunable conjuncts, not one opaque expression", 2, guarded.get(0).filters().size());
    }

    /**
     * A filter above a {@code LIMIT} must not become a pruning seed. {@code SORT id | LIMIT 4 | WHERE year == 2025}
     * takes four rows and filters them afterwards; pruning the non-2025 files first would refill the limit window from
     * the survivors and return rows the query never asked for. The seed must be dropped at the cardinality-sensitive
     * node, leaving the relation unguarded (full scan, correct answer).
     */
    public void testGuardedRelationsDoesNotSeedPastLimit() {
        ExternalRelation relation = externalRelation();
        Expression year = new Equals(SRC, relation.output().get(0), new Literal(SRC, 2025, DataType.INTEGER));
        LogicalPlan fragment = new Filter(SRC, new Limit(SRC, new Literal(SRC, 4, DataType.INTEGER), relation), year);

        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(fragment);

        assertEquals(1, guarded.size());
        assertTrue(
            "a filter above a LIMIT must not prune the source — LIMIT does not commute with WHERE",
            guarded.get(0).filters().isEmpty()
        );
    }

    /**
     * The row demand must not survive a command that changes the row count. {@code LIMIT 5} above a {@code WHERE}
     * asks for five rows <em>after</em> filtering, so the relation below it cannot be told to stop after five: the
     * filter may reject every one of them. Carrying the demand past the filter makes the scan plan too few splits
     * and the query return fewer rows than it asked for.
     * <p>
     * The rule is carried by the {@link Streaming} marker, which
     * {@code Filter} deliberately does not implement, and nothing else enforces it - so this is the assertion that
     * keeps the marker honest.
     */
    public void testTheRowDemandDoesNotSurviveAFilter() {
        ExternalRelation relation = externalRelation();
        Expression year = new Equals(SRC, relation.output().get(0), new Literal(SRC, 2025, DataType.INTEGER));
        LogicalPlan fragment = new Limit(SRC, new Literal(SRC, 5, DataType.INTEGER), new Filter(SRC, relation, year));

        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(fragment);

        assertEquals(1, guarded.size());
        assertEquals("a filtered limit leaves the relation with no demand at all", FormatReader.NO_LIMIT, guarded.get(0).rowLimit());
        assertTrue("and marks the source so discovery can footer-plan a first wave", guarded.get(0).filteredLimit());
    }

    /**
     * A demand below an aggregate is kept, because there it is a demand on the source: {@code LIMIT 5 | STATS COUNT(*)}
     * counts five rows and reading enough files for five rows is the whole answer. Without this the test above would
     * pass with the mechanism simply switched off.
     */
    public void testADemandBelowAnAggregateIsKept() {
        ExternalRelation relation = externalRelation();
        LogicalPlan limited = new Limit(SRC, new Literal(SRC, 5, DataType.INTEGER), relation);
        LogicalPlan fragment = new Aggregate(
            SRC,
            limited,
            List.of(),
            List.of(new Alias(SRC, "c", new Count(SRC, new Literal(SRC, 1, DataType.INTEGER))))
        );

        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(fragment);

        assertEquals(1, guarded.size());
        assertEquals("the demand is on the source here, so it stands", 5, guarded.get(0).rowLimit());
    }

    /**
     * A command that promises not to change the row count passes the demand through. That promise is the
     * {@link Streaming} marker, and this is the direction of it that matters for speed: without it every query
     * with a {@code KEEP} or an {@code EVAL} above its {@code LIMIT} would plan the whole dataset.
     */
    public void testTheRowDemandPassesThroughAStreamingCommand() {
        ExternalRelation relation = externalRelation();
        LogicalPlan projected = new Project(SRC, relation, List.of(relation.output().get(0)));
        assertTrue("the fixture must actually be a Streaming command", projected instanceof Streaming);
        LogicalPlan fragment = new Limit(SRC, new Literal(SRC, 5, DataType.INTEGER), projected);

        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(fragment);

        assertEquals(1, guarded.size());
        assertEquals("a projection cannot change how many rows arrive", 5, guarded.get(0).rowLimit());

        LogicalPlan evaled = new Eval(SRC, relation, List.of(new Alias(SRC, "x", relation.output().get(0))));
        assertTrue("EVAL is Streaming", evaled instanceof Streaming);
        LogicalPlan evalFragment = new Limit(SRC, new Literal(SRC, 5, DataType.INTEGER), evaled);
        assertEquals("an EVAL cannot change how many rows arrive", 5, SplitDiscoveryPhase.guardedRelations(evalFragment).get(0).rowLimit());
    }

    /**
     * Sorting and aggregating both do change which rows, or how many, come back, so neither may carry a demand:
     * {@code SORT x | LIMIT 5} needs every row before it knows which five, and an aggregate needs every row
     * full stop. Stopping the scan early under either returns an answer computed from part of the dataset.
     */
    public void testTheRowDemandDoesNotSurviveASortOrAnAggregate() {
        ExternalRelation relation = externalRelation();
        Attribute first = relation.output().get(0);

        LogicalPlan sorted = new Limit(
            SRC,
            new Literal(SRC, 5, DataType.INTEGER),
            new OrderBy(SRC, relation, List.of(new Order(SRC, first, Order.OrderDirection.ASC, Order.NullsPosition.LAST)))
        );
        assertEquals(
            "a sort must see every row before it knows which five",
            FormatReader.NO_LIMIT,
            SplitDiscoveryPhase.guardedRelations(sorted).get(0).rowLimit()
        );
        assertFalse(
            "a sort is not a filtered LIMIT, so discovery still plans every file",
            SplitDiscoveryPhase.guardedRelations(sorted).get(0).filteredLimit()
        );

        LogicalPlan aggregated = new Limit(
            SRC,
            new Literal(SRC, 5, DataType.INTEGER),
            new Aggregate(SRC, relation, List.of(), List.of(first))
        );
        assertEquals(
            "and an aggregate needs every row",
            FormatReader.NO_LIMIT,
            SplitDiscoveryPhase.guardedRelations(aggregated).get(0).rowLimit()
        );
        assertFalse("an aggregate is not a filtered LIMIT", SplitDiscoveryPhase.guardedRelations(aggregated).get(0).filteredLimit());
    }

    /** Nested limits: the outer one cannot ask for more than the inner one produced, so the smaller wins. */
    public void testNestedLimitsCarryTheSmaller() {
        ExternalRelation relation = externalRelation();
        LogicalPlan outerSmaller = new Limit(
            SRC,
            new Literal(SRC, 3, DataType.INTEGER),
            new Limit(SRC, new Literal(SRC, 5, DataType.INTEGER), relation)
        );
        LogicalPlan innerSmaller = new Limit(
            SRC,
            new Literal(SRC, 5, DataType.INTEGER),
            new Limit(SRC, new Literal(SRC, 3, DataType.INTEGER), relation)
        );

        assertEquals(3, SplitDiscoveryPhase.guardedRelations(outerSmaller).get(0).rowLimit());
        assertEquals(3, SplitDiscoveryPhase.guardedRelations(innerSmaller).get(0).rowLimit());
    }

    /** The complement: with nothing between the limit and the relation, the demand does reach it. */
    public void testTheRowDemandReachesARelationDirectlyUnderTheLimit() {
        LogicalPlan fragment = new Limit(SRC, new Literal(SRC, 5, DataType.INTEGER), externalRelation());

        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(fragment);

        assertEquals(1, guarded.size());
        assertEquals("an unfiltered limit is the case the budget exists for", 5, guarded.get(0).rowLimit());
        assertFalse("an unfiltered limit is not a filtered LIMIT", guarded.get(0).filteredLimit());
    }

    /** The complement: with the filter <em>below</em> the limit, WHERE genuinely runs first and pruning is sound. */
    public void testGuardedRelationsSeedsFilterBelowLimit() {
        ExternalRelation relation = externalRelation();
        Expression year = new Equals(SRC, relation.output().get(0), new Literal(SRC, 2025, DataType.INTEGER));
        LogicalPlan fragment = new Limit(SRC, new Literal(SRC, 4, DataType.INTEGER), new Filter(SRC, relation, year));

        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(fragment);

        assertEquals(1, guarded.size());
        assertEquals("a filter below the LIMIT still prunes", List.of(year), guarded.get(0).filters());
    }

    /**
     * The physical twin of {@link #testGuardedRelationsDoesNotSeedPastLimit}: a {@code FilterExec} above a
     * {@code LimitExec} must not reach the source either. The two walks encode the same rule and have to agree — the
     * whole reason this bug existed is that a second path was added and the rule was not carried over to it.
     */
    public void testFilterExecAboveLimitExecDoesNotReachSource() {
        FileList fileList = createFileList(2);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        LimitExec limit = new LimitExec(SRC, exec, new Literal(SRC, 4, DataType.INTEGER), null);
        Expression year = new Equals(SRC, outputAttr(exec, "year"), new Literal(SRC, 2025, DataType.INTEGER));
        FilterExec filter = new FilterExec(SRC, limit, year);

        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplits(filter, factories);

        assertTrue(
            "a filter above a LIMIT must not prune the source on the physical path either",
            recorder.lastContext.filterHints().isEmpty()
        );
    }

    /**
     * The minimum transport version of the cluster must reach the split provider, which uses it to keep header-dependent files whole
     * when an older node could not read a split of them. The overloads that do not take a version assume the current one.
     */
    public void testMinTransportVersionReachesTheProvider() {
        TransportVersion minimum = TransportVersionUtils.randomVersionNotSupporting(
            FileSplitProvider.ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT
        );
        ExternalSourceExec exec = createExternalSourceExec(createFileList(2), "parquet");
        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            FormatReader.NO_LIMIT,
            null,
            0,
            minimum
        );
        assertEquals("the cluster minimum is handed to the provider", minimum, recorder.lastContext.minTransportVersion());

        // The coordinator plans through the async path, so that one has to carry the version as well.
        recorder = new RecordingSplitProvider();
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            exec,
            Map.of("parquet", testFactory(recorder)),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            FormatReader.NO_LIMIT,
            PlanningMemory.NONE,
            0,
            minimum,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            future
        );
        future.actionGet(30, TimeUnit.SECONDS);
        assertEquals("async: the cluster minimum is handed to the provider", minimum, recorder.lastContext.minTransportVersion());

        recorder = new RecordingSplitProvider();
        SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(recorder)));
        assertEquals(
            "callers that do not know the cluster minimum assume the current version",
            TransportVersion.current(),
            recorder.lastContext.minTransportVersion()
        );
    }

    /** An unfiltered relation is guarded by nothing: every file must be read, and no conjunct may be invented. */
    public void testGuardedRelationsWithoutFilterHasEmptySeed() {
        ExternalRelation relation = externalRelation();

        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(relation);

        assertEquals(1, guarded.size());
        assertTrue("no Filter above the relation means no pruning seed", guarded.get(0).filters().isEmpty());
    }

    /** An ExternalRelation with `year`/`month` output attributes, standing in for a Hive-partitioned dataset. */
    private static ExternalRelation externalRelation() {
        List<Attribute> output = List.of(fieldAttr("year", DataType.INTEGER), fieldAttr("month", DataType.INTEGER));
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            ExternalSchema.fieldsOf(output),
            "parquet",
            "s3://bucket/data/*.parquet",
            null,
            null,
            Map.of(),
            Map.of()
        );
        return new ExternalRelation(SRC, "s3://bucket/data/*.parquet", metadata, output, FileList.UNRESOLVED, Map.of());
    }

    public void testScanStatsZeroWhenNoSplitsDiscovered() {
        ExternalSourceExec exec = createExternalSourceExec(FileList.UNRESOLVED, "parquet");
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(new FileSplitProvider()));

        SplitDiscoveryPhase.Result result = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );

        assertEquals(0, result.filesScanned());
        assertEquals(0, result.splitsScanned());
        assertEquals(0L, result.bytesPlanned());
    }

    /**
     * Exhaustive prune: a resolved, non-empty fileList whose split discovery yields nothing (every file pruned) must
     * have its {@link ExternalSourceExec} swapped to read {@link FileList#EMPTY} and drop {@code schemaMap}, so the
     * read path scans nothing and the coordinator does not keep the per-file schema. Stats stay honestly zero.
     */
    public void testExhaustivelyPrunedResolvedFileListSwappedToEmpty() {
        FileList fileList = createFileList(3); // resolved, non-empty
        StoragePath schemaPath = StoragePath.of("s3://bucket/data/a.parquet");
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet").withSchemaMap(
            Map.of(schemaPath, new SchemaReconciliation.FileSchemaInfo(ExternalSchema.EMPTY, null, null))
        );
        assertFalse(exec.schemaMap().isEmpty());
        // A provider that exhaustively prunes: zero splits out, reported as a row-count-safe prune.
        Map<String, ExternalSourceFactory> factories = Map.of(
            "parquet",
            testFactory(new FixedSplitProvider(new SplitDiscoveryResult(List.of(), 0, true, 0L)))
        );

        SplitDiscoveryPhase.Result result = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );

        assertTrue(result.plan() instanceof ExternalSourceExec);
        ExternalSourceExec resolved = (ExternalSourceExec) result.plan();
        assertSame("an exhaustively-pruned resolved fileList must be swapped to FileList.EMPTY", FileList.EMPTY, resolved.fileList());
        assertTrue("an exhaustive prune drops the per-file schema map", resolved.schemaMap().isEmpty());
        assertTrue(resolved.splits().isEmpty());
        assertEquals(0, result.filesScanned());
        assertEquals(0, result.splitsScanned());
        assertEquals(0L, result.bytesPlanned());
    }

    /**
     * Empty splits are NOT enough to swap: when the provider reports the empty result is not an exhaustive prune
     * (unresolved glob, empty file list, or a provider that cannot certify a filter contradiction), the source
     * must fall through unchanged to the whole read so the row filter runs.
     */
    public void testEmptySplitsNotExhaustivelyPrunedNotSwapped() {
        FileList fileList = createFileList(3); // resolved, non-empty
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        // Zero splits, but explicitly NOT an exhaustive prune.
        Map<String, ExternalSourceFactory> factories = Map.of(
            "parquet",
            testFactory(new FixedSplitProvider(new SplitDiscoveryResult(List.of(), 0, false, 0L)))
        );

        PhysicalPlan result = SplitDiscoveryPhase.resolveExternalSplits(exec, factories);

        assertSame("a non-exhaustive empty result must fall through unchanged, not be swapped to EMPTY", exec, result);
        assertSame("the resolved fileList must be preserved for the whole read", fileList, ((ExternalSourceExec) result).fileList());
    }

    public void testNonExhaustiveEmptyResultAccountsWholeRead() {
        FileList fileList = createFileList(3);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        Map<String, ExternalSourceFactory> factories = Map.of(
            "parquet",
            testFactory(new FixedSplitProvider(new SplitDiscoveryResult(List.of(), 0, false, 0L)))
        );

        SplitDiscoveryPhase.Result result = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );

        assertSame("a non-exhaustive empty result must fall through unchanged, not be swapped to EMPTY", exec, result.plan());
        assertEquals("the whole read that follows scans every file in the resolved list", 3, result.filesScanned());
        assertEquals("the whole read processes each file as one unit", 3, result.splitsScanned());
        assertEquals("the whole read scans the listed bytes", 600L, result.bytesPlanned());
    }

    public void testNonExhaustiveEmptyResultSkipsUnknownSizes() {
        FileList fileList = GlobExpander.fileListOf(
            List.of(
                new StorageEntry(StoragePath.of("s3://bucket/data/a.parquet"), 100, Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://bucket/data/b.parquet"), 0, Instant.EPOCH)
            ),
            "s3://bucket/data/*.parquet"
        );
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        Map<String, ExternalSourceFactory> factories = Map.of(
            "parquet",
            testFactory(new FixedSplitProvider(new SplitDiscoveryResult(List.of(), 0, false, 0L)))
        );

        SplitDiscoveryPhase.Result result = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );

        assertSame(exec, result.plan());
        assertEquals(2, result.filesScanned());
        assertEquals(2, result.splitsScanned());
        assertEquals("only the known size contributes to the byte sum", 100L, result.bytesPlanned());
    }

    /**
     * An unresolved fileList (glob not yet expanded — resolved and read at runtime) must NOT be swapped when discovery
     * returns no splits: there is nothing to prune yet, and swapping to EMPTY would make the source read nothing at
     * all. It falls through unchanged to the runtime whole-fileList read.
     */
    public void testUnresolvedFileListNotSwappedOnEmptySplits() {
        ExternalSourceExec exec = createExternalSourceExec(FileList.UNRESOLVED, "parquet");
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(new RecordingSplitProvider()));

        PhysicalPlan result = SplitDiscoveryPhase.resolveExternalSplits(exec, factories);

        assertSame("an unresolved fileList must fall through unchanged, not be swapped to EMPTY", exec, result);
        assertSame(FileList.UNRESOLVED, ((ExternalSourceExec) result).fileList());
    }

    /**
     * A non-splitting SINGLE/connector source (no resolved fileList, carries {@link FileList#UNRESOLVED} in
     * production) returns empty splits by design and must be left untouched — the whole-read at runtime is the
     * intended behavior, not an exhaustive prune.
     */
    public void testSingleProviderLeavesUnresolvedFileListUnchanged() {
        ExternalSourceExec exec = createExternalSourceExec(FileList.UNRESOLVED, "unknown_type");

        PhysicalPlan result = SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of());

        assertSame("SINGLE provider on an unresolved fileList must not be swapped to EMPTY", exec, result);
    }

    /**
     * An already-empty glob ({@link FileList#EMPTY}, {@code fileCount() == 0}) reads nothing regardless, so the
     * {@code fileCount() > 0} guard leaves it untouched — no redundant swap.
     */
    public void testAlreadyEmptyFileListNotReswapped() {
        ExternalSourceExec exec = createExternalSourceExec(FileList.EMPTY, "parquet");
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(new RecordingSplitProvider()));

        SplitDiscoveryPhase.Result result = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );

        assertSame("an already-empty glob needs no swap", exec, result.plan());
        assertEquals("an already-empty glob reads nothing", 0, result.filesScanned());
        assertEquals(0, result.splitsScanned());
        assertEquals(0L, result.bytesPlanned());
    }

    /** {@link ExternalRelation#withFileList} swaps only the fileList, preserving the rest of the relation. */
    public void testExternalRelationWithFileListSwapsOnlyFileList() {
        ExternalRelation relation = externalRelation();
        assertSame(FileList.UNRESOLVED, relation.fileList());

        ExternalRelation swapped = relation.withFileList(FileList.EMPTY);

        assertSame(FileList.EMPTY, swapped.fileList());
        assertEquals(relation.sourcePath(), swapped.sourcePath());
        assertEquals(relation.output(), swapped.output());
        assertEquals(relation.metadata(), swapped.metadata());
    }

    public void testFilterExecAboveExternalSourceCollectsFilters() {
        FileList fileList = createFileList(2);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        Expression condition = new Equals(SRC, outputAttr(exec, "year"), new Literal(SRC, 2024, DataType.INTEGER));
        FilterExec filter = new FilterExec(SRC, exec, condition);

        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplits(filter, factories);

        assertEquals(1, recorder.lastContext.filterHints().size());
    }

    /**
     * Fragment-path seeding: when the {@code ExternalSourceExec} is lowered from an isolated {@code ExternalRelation}
     * — no surviving {@code FilterExec} ancestor — the coordinator must seed the recursive walk with the fragment's
     * partition-column filter conjuncts, or L1 partition pruning never sees them.
     * Asserts the seed overload plumbs {@code seedFilters} through to {@link SplitDiscoveryContext#filterHints()}.
     */
    public void testSeedFiltersReachContextWithoutFilterExec() {
        FileList fileList = createFileList(2);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        // The seed filter references the relation's own `year` output attribute (matching NameId), so the
        // output-binding guard keeps it.
        Expression seed = new Equals(SRC, outputAttr(exec, "year"), new Literal(SRC, 2025, DataType.INTEGER));

        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(seed)
        );

        assertEquals(
            "seed filter must reach the split-discovery context on the fragment path",
            1,
            recorder.lastContext.filterHints().size()
        );
        assertSame(seed, recorder.lastContext.filterHints().get(0));
    }

    /**
     * Shadowing guard: a seed conjunct that references an attribute NOT in the relation's output — e.g. a downstream
     * {@code EVAL year = ...} that shadows the partition column with a fresh {@code NameId} — must be dropped before
     * pruning, so the split provider never prunes files by the path partition value for a
     * row-derived column. Binding is by id, not name: a same-named attribute with a different id is not kept.
     */
    public void testSeedFilterOverShadowingAttributeIsDropped() {
        FileList fileList = createFileList(2);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        // A fresh `year` FieldAttribute — same NAME as the relation's `year` output column, but a distinct NameId,
        // standing in for a downstream-generated (EVAL/DISSECT/GROK) column. The guard must drop the filter over it.
        Expression shadowing = new Equals(SRC, fieldAttr("year", DataType.INTEGER), new Literal(SRC, 2025, DataType.INTEGER));

        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(shadowing)
        );

        assertTrue(
            "a filter over a shadowing (non-output) attribute must be dropped, not used to prune",
            recorder.lastContext.filterHints().isEmpty()
        );
    }

    public void testMultipleExternalSourcesEachGetOwnSplits() {
        FileList fileList1 = createFileList(2);
        FileList fileList2 = createFileList(3);
        ExternalSourceExec exec1 = createExternalSourceExec(fileList1, "parquet");
        ExternalSourceExec exec2 = createExternalSourceExec(fileList2, "csv");

        LimitExec limit = new LimitExec(SRC, exec1, new Literal(SRC, 10, DataType.INTEGER), null);

        Map<String, ExternalSourceFactory> factories = Map.of(
            "parquet",
            testFactory(new FileSplitProvider()),
            "csv",
            testFactory(new FileSplitProvider())
        );

        PhysicalPlan result1 = SplitDiscoveryPhase.resolveExternalSplits(limit, factories);
        PhysicalPlan result2 = SplitDiscoveryPhase.resolveExternalSplits(exec2, factories);

        ExternalSourceExec resolved1 = (ExternalSourceExec) ((LimitExec) result1).child();
        ExternalSourceExec resolved2 = (ExternalSourceExec) result2;

        assertEquals(2, resolved1.splits().size());
        assertEquals(3, resolved2.splits().size());
    }

    public void testUnknownSourceTypeDefaultsToSingleProvider() {
        FileList fileList = createFileList(3);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "unknown_type");

        Map<String, ExternalSourceFactory> factories = Map.of();

        PhysicalPlan result = SplitDiscoveryPhase.resolveExternalSplits(exec, factories);

        assertTrue(result instanceof ExternalSourceExec);
        ExternalSourceExec resolved = (ExternalSourceExec) result;
        assertTrue(resolved.splits().isEmpty());
    }

    public void testSplitCountMatchesFileCount() {
        int fileCount = randomIntBetween(1, 10);
        FileList fileList = createFileList(fileCount);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");

        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(new FileSplitProvider()));

        PhysicalPlan result = SplitDiscoveryPhase.resolveExternalSplits(exec, factories);

        ExternalSourceExec resolved = (ExternalSourceExec) result;
        assertEquals(fileCount, resolved.splits().size());
    }

    public void testFiltersFromDifferentBranchesAreNotMixed() {
        FileList fileList1 = createFileList(2);
        FileList fileList2 = createFileList(2);
        ExternalSourceExec exec1 = createExternalSourceExec(fileList1, "parquet");
        ExternalSourceExec exec2 = createExternalSourceExec(fileList2, "csv");

        Expression cond1 = new Equals(SRC, outputAttr(exec1, "year"), new Literal(SRC, 2024, DataType.INTEGER));
        FilterExec filter1 = new FilterExec(SRC, exec1, cond1);

        Expression cond2 = new Equals(SRC, outputAttr(exec2, "month"), new Literal(SRC, 6, DataType.INTEGER));
        FilterExec filter2 = new FilterExec(SRC, exec2, cond2);

        RecordingSplitProvider recorder1 = new RecordingSplitProvider();
        RecordingSplitProvider recorder2 = new RecordingSplitProvider();

        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder1), "csv", testFactory(recorder2));

        SplitDiscoveryPhase.resolveExternalSplits(filter1, factories);
        SplitDiscoveryPhase.resolveExternalSplits(filter2, factories);

        assertEquals(1, recorder1.lastContext.filterHints().size());
        assertEquals(1, recorder2.lastContext.filterHints().size());
    }

    public void testNestedFiltersAccumulateForDescendantSource() {
        FileList fileList = createFileList(2);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        Expression cond1 = new Equals(SRC, outputAttr(exec, "year"), new Literal(SRC, 2024, DataType.INTEGER));
        Expression cond2 = new Equals(SRC, outputAttr(exec, "month"), new Literal(SRC, 6, DataType.INTEGER));
        FilterExec inner = new FilterExec(SRC, exec, cond1);
        FilterExec outer = new FilterExec(SRC, inner, cond2);

        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplits(outer, factories);

        assertEquals(2, recorder.lastContext.filterHints().size());
    }

    public void testCancellationSignalThreadedIntoContext() {
        FileList fileList = createFileList(2);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");

        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplitsWithStats(exec, factories, SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES, () -> true);

        assertNotNull(recorder.lastContext);
        assertTrue(
            "cancellation signal must be threaded into the split discovery context",
            recorder.lastContext.isCancelled().getAsBoolean()
        );
    }

    /**
     * The reserver the caller named is the one the provider reserves through, on both paths. A relation whose schema
     * listing was a prefix lists the dataset again inside discovery, and those entries are heap the query holds: if
     * the phase drops the reserver on the way down, that listing is allocated against nothing and the breaker never
     * sees it. Reserving a byte through what the provider was handed is what proves the wire, so a phase passing
     * PlanningMemory.NONE - or null - leaves the counter at zero and fails here.
     */
    public void testTheListingReserverReachesSyncAndAsyncDiscovery() {
        ExternalSourceExec exec = createExternalSourceExec(createFileList(2), "parquet");
        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));
        AtomicLong reserved = new AtomicLong();
        PlanningMemory memory = reserved::addAndGet;

        SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            FormatReader.NO_LIMIT,
            memory
        );
        assertNotNull(recorder.lastContext.listingMemory());
        recorder.lastContext.listingMemory().reserve(7L);
        assertEquals("the sync path must hand the provider the caller's own reserver", 7L, reserved.get());

        recorder.lastContext = null;
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            FormatReader.NO_LIMIT,
            memory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            future
        );
        future.actionGet(30, TimeUnit.SECONDS);
        assertNotNull(recorder.lastContext.listingMemory());
        recorder.lastContext.listingMemory().reserve(11L);
        assertEquals("the async path must hand the provider the same reserver", 18L, reserved.get());
    }

    /**
     * The phase's own overloads name a reserver that refuses nothing rather than leaving one unset. Reserving
     * through it must not throw and must not reach any budget. The context's convenience constructors still
     * admit null, which {@code FileSplitProvider.scanMemory} is what reads; this pins the phase, not that.
     */
    public void testDiscoveryWithNoReserverNamedReservesNothing() {
        ExternalSourceExec exec = createExternalSourceExec(createFileList(2), "parquet");
        RecordingSplitProvider recorder = new RecordingSplitProvider();

        SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(recorder)));

        assertSame(PlanningMemory.NONE, recorder.lastContext.listingMemory());
        recorder.lastContext.listingMemory().reserve(Long.MAX_VALUE);
    }

    /**
     * A demand seeded for the relation reaches only a relation handed in bare. Under a filter it must not arrive: the
     * budget would stop the scan once the unfiltered rows covered it, and the filtered LIMIT would answer short with
     * nothing to say so. Production hands the fragment path a bare relation, so this pins the walk against the day
     * something hands it more.
     */
    public void testASeededDemandDoesNotSurviveAPhysicalFilter() {
        ExternalSourceExec exec = createExternalSourceExec(createFileList(2), "parquet");
        Expression year = new Equals(SRC, outputAttr(exec, "year"), new Literal(SRC, 2025, DataType.INTEGER));
        FilterExec filtered = new FilterExec(SRC, exec, year);
        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            filtered,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            5,
            PlanningMemory.NONE
        );
        assertEquals("sync: the demand stopped at the filter", FormatReader.NO_LIMIT, recorder.lastContext.rowLimit());

        recorder.lastContext = null;
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            filtered,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            5,
            PlanningMemory.NONE,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            future
        );
        future.actionGet(30, TimeUnit.SECONDS);
        assertEquals("async: the demand stopped at the filter", FormatReader.NO_LIMIT, recorder.lastContext.rowLimit());
    }

    /** The same seed on a bare relation does arrive, so the test above is not passing because nothing ever does. */
    public void testASeededDemandReachesABareRelation() {
        ExternalSourceExec exec = createExternalSourceExec(createFileList(2), "parquet");
        RecordingSplitProvider recorder = new RecordingSplitProvider();

        SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            Map.of("parquet", testFactory(recorder)),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            5,
            PlanningMemory.NONE
        );
        assertEquals(5, recorder.lastContext.rowLimit());
    }

    /**
     * What discovery warns about reaches the response whether or not it produced splits. A partition value the
     * dataset's type cannot hold reads null in the rows a user gets back, and a relation that was pruned or fell
     * through to a whole read has no other signal - so dropping the warning there loses it on the queries least able
     * to spare it.
     */
    public void testWarningsSurviveAResultWithNoSplits() {
        ExternalSourceExec exec = createExternalSourceExec(createFileList(2), "parquet");
        Map<String, ExternalSourceFactory> factories = Map.of(
            "parquet",
            testFactory(
                new FixedSplitProvider(
                    new SplitDiscoveryResult(List.of(), 0, false, 0L, null, null, List.of("a partition value did not fit"))
                )
            )
        );

        SplitDiscoveryPhase.Result result = SplitDiscoveryPhase.resolveExternalSplitsWithStats(exec, factories, 1000);

        assertEquals(List.of("a partition value did not fit"), result.warnings());
    }

    public void testDefaultContextIsNotCancelled() {
        FileList fileList = createFileList(2);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");

        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplits(exec, factories);

        assertNotNull(recorder.lastContext);
        assertFalse(recorder.lastContext.isCancelled().getAsBoolean());
    }

    public void testMetadataBindingsReachSyncAndAsyncDiscovery() {
        ExternalSourceExec exec = createExternalSourceExec(createFileList(1), "parquet").withAttributes(
            List.of(
                fieldAttr("_index", DataType.KEYWORD),
                new ExternalMetadataAttribute(SRC, "_version", DataType.LONG),
                new ExternalMetadataAttribute(SRC, "_id", DataType.KEYWORD),
                new ExternalMetadataAttribute(SRC, FileMetadataColumns.RECORD_REF, DataType.KEYWORD)
            )
        );
        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));
        Set<String> expected = Set.of("_version", "_id", FileMetadataColumns.RECORD_REF);

        SplitDiscoveryPhase.resolveExternalSplits(exec, factories);
        assertEquals(expected, recorder.lastContext.metadataColumnNames());

        recorder.lastContext = null;
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            future
        );
        future.actionGet(30, TimeUnit.SECONDS);
        assertEquals(expected, recorder.lastContext.metadataColumnNames());
    }

    /**
     * {@link ExternalMetadataAttribute} extends {@code TypedAttribute}, not the final
     * {@code MetadataAttribute}, so an {@code instanceof MetadataAttribute} test lets every bound
     * metadata column through. Discovery would then count the name as a projected data column and
     * narrow per-file mappings against a column the reader never produces in the data channel.
     */
    public void testQuerySchemaExcludesBoundMetadataColumns() {
        ExternalSourceExec exec = createExternalSourceExec(createFileList(1), "parquet").withAttributes(
            List.of(
                fieldAttr("id", DataType.LONG),
                new ExternalMetadataAttribute(SRC, FileMetadataColumns.PATH, DataType.KEYWORD),
                new MetadataAttribute(SRC, "_index", DataType.KEYWORD, false),
                fieldAttr("year", DataType.INTEGER)
            )
        );
        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplits(exec, factories);

        // `year` survives: buildFileTasks strips partition columns separately, via stripPartitionColumns.
        assertEquals(List.of("id", "year"), schemaNames(recorder.lastContext));

        recorder.lastContext = null;
        discoverAsync(exec, factories);
        assertEquals(List.of("id", "year"), schemaNames(recorder.lastContext));
    }

    public void testRetainedPartitionKeysFollowPostPruneOutput() {
        StoragePath path = StoragePath.of("s3://bucket/data/year=2024/a.parquet");
        PartitionMetadata partitions = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of(path, Map.of("year", 2024)));
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(path, 100, Instant.EPOCH)),
            "s3://bucket/data/year=*/a.parquet",
            partitions
        );
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet").withAttributes(
            List.of(
                fieldAttr("id", DataType.LONG),
                fieldAttr("year", DataType.INTEGER),
                new ExternalMetadataAttribute(SRC, FileMetadataColumns.SIZE, DataType.LONG),
                new ExternalMetadataAttribute(SRC, FileMetadataColumns.RECORD_REF, DataType.LONG)
            )
        );
        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplits(exec, factories);
        assertEquals(Set.of("year", FileMetadataColumns.SIZE), recorder.lastContext.retainedPartitionKeys());

        recorder.lastContext = null;
        discoverAsync(exec, factories);
        assertEquals(Set.of("year", FileMetadataColumns.SIZE), recorder.lastContext.retainedPartitionKeys());

        ExternalSourceExec dataOnly = exec.withAttributes(List.of(fieldAttr("id", DataType.LONG)));
        recorder.lastContext = null;
        SplitDiscoveryPhase.resolveExternalSplits(dataOnly, factories);
        assertEquals(Set.of(), recorder.lastContext.retainedPartitionKeys());
    }

    public void testRetainedPartitionKeysOmitDerivedLocation() throws Exception {
        StoragePath path = StoragePath.of("s3://bucket/data/year=2024/a.parquet");
        PartitionMetadata partitions = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of(path, Map.of("year", 2024)));
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(path, 100, Instant.EPOCH)),
            "s3://bucket/data/year=*/a.parquet",
            partitions
        );
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet").withAttributes(
            List.of(
                fieldAttr("year", DataType.INTEGER),
                new ExternalMetadataAttribute(SRC, FileMetadataColumns.PATH, DataType.KEYWORD),
                new ExternalMetadataAttribute(SRC, FileMetadataColumns.NAME, DataType.KEYWORD),
                new ExternalMetadataAttribute(SRC, FileMetadataColumns.DIRECTORY, DataType.KEYWORD),
                new ExternalMetadataAttribute(SRC, FileMetadataColumns.SIZE, DataType.LONG),
                new ExternalMetadataAttribute(SRC, FileMetadataColumns.MODIFIED, DataType.DATETIME),
                new ExternalMetadataAttribute(SRC, FileMetadataColumns.RECORD_REF, DataType.LONG)
            )
        );
        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        Set<String> expected = Set.of("year", FileMetadataColumns.SIZE, FileMetadataColumns.MODIFIED);
        SplitDiscoveryPhase.resolveExternalSplits(exec, factories);
        assertEquals(expected, recorder.lastContext.retainedPartitionKeys());

        recorder.lastContext = null;
        discoverAsync(exec, factories);
        assertEquals(expected, recorder.lastContext.retainedPartitionKeys());
    }

    /**
     * A query that projects only metadata leaves no data columns, which is the same shape
     * {@code COUNT(*)} already produces: the prune is skipped and {@code adaptSchema} short-circuits
     * on the empty query schema rather than the reader widening to every column.
     */
    public void testMetadataOnlyProjectionYieldsEmptyQuerySchema() {
        ExternalSourceExec exec = createExternalSourceExec(createFileList(2), "parquet").withAttributes(
            List.of(new ExternalMetadataAttribute(SRC, "_index", DataType.KEYWORD))
        );
        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplits(exec, factories);

        assertTrue(recorder.lastContext.querySchema().isEmpty());
    }

    public void testNoFiltersWhenNoFilterExecInPlan() {
        FileList fileList = createFileList(2);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        LimitExec limit = new LimitExec(SRC, exec, new Literal(SRC, 10, DataType.INTEGER), null);

        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));

        SplitDiscoveryPhase.resolveExternalSplits(limit, factories);

        assertTrue(recorder.lastContext.filterHints().isEmpty());
    }

    /**
     * Default {@link SplitProvider#discoverSplitsAsync} wraps sync discovery on the executor so
     * connectors keep a one-line {@code discoverSplits}. The inbound thread must still return.
     */
    public void testDiscoverSplitsAsyncDefaultWrapDoesNotBlockCaller() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        SplitProvider delayed = new SplitProvider() {
            @Override
            public SplitDiscoveryResult discoverSplits(SplitDiscoveryContext context) {
                started.countDown();
                try {
                    if (release.await(30, TimeUnit.SECONDS) == false) {
                        throw new AssertionError("timed out waiting to release sync wrap");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                return SplitDiscoveryResult.EMPTY;
            }
        };
        ExternalSourceExec exec = createExternalSourceExec(createFileList(2), "parquet");
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(delayed));
        ExecutorService executor = Executors.newFixedThreadPool(1);
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        try {
            SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
                exec,
                factories,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                List.of(),
                executor,
                future
            );
            assertTrue("wrap must start on the executor after the caller returns", started.await(10, TimeUnit.SECONDS));
            assertFalse(future.isDone());
            release.countDown();
            assertNotNull(future.actionGet(30, TimeUnit.SECONDS).plan());
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    public void testDiscoverSplitsAsyncMatchesSyncForFixedProvider() throws Exception {
        FileList fileList = createFileList(3);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        SplitDiscoveryResult fixed = new SplitDiscoveryResult(List.of(), 0, true, 0L);
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(new FixedSplitProvider(fixed)));

        SplitDiscoveryPhase.Result sync = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            future
        );
        SplitDiscoveryPhase.Result async = future.actionGet(30, TimeUnit.SECONDS);
        assertEquals(sync.filesScanned(), async.filesScanned());
        assertEquals(FileList.EMPTY, ((ExternalSourceExec) async.plan()).fileList());
        assertEquals(((ExternalSourceExec) sync.plan()).fileList(), ((ExternalSourceExec) async.plan()).fileList());
    }

    /**
     * Async discovery must not grow the stack with plan depth. A provider that completes inline is the worst case: a
     * listener per plan node keeps every level on the stack, and a few hundred chained commands were enough to overflow
     * a 1 MB search thread and halt the node. Compares stack depths rather than provoking an overflow, because the depth
     * at which a thread overflows varies with JIT state.
     */
    public void testAsyncDiscoveryStackDepthDoesNotGrowWithPlanDepth() {
        int[] shallow = asyncDiscoveryStackDepths(deepPlan(1));
        int[] deep = asyncDiscoveryStackDepths(deepPlan(500));
        assertThat("stack depth when discovery reaches the provider", deep[0] - shallow[0], lessThan(10));
        assertThat("stack depth when discovery completes", deep[1] - shallow[1], lessThan(10));
    }

    /**
     * Async discovery must not grow the stack with the number of sources either. Sources are resolved one after another,
     * so a chain that nests a listener per source grows the stack the same way when every source completes inline.
     */
    public void testAsyncDiscoveryStackDepthDoesNotGrowWithSourceCount() {
        int[] narrow = asyncDiscoveryStackDepths(widePlan(1));
        int[] wide = asyncDiscoveryStackDepths(widePlan(500));
        assertThat("stack depth when discovery reaches the provider", wide[0] - narrow[0], lessThan(10));
        assertThat("stack depth when discovery completes", wide[1] - narrow[1], lessThan(10));
    }

    /** Async discovery fails with the first failing source and doesn't go on to discover the rest. */
    public void testAsyncDiscoveryStopsAtTheFirstFailure() {
        AtomicLong calls = new AtomicLong();
        SplitProvider failing = context -> {
            calls.incrementAndGet();
            throw new IllegalStateException("boom");
        };
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            widePlan(3),
            Map.of("parquet", testFactory(failing)),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            future
        );
        Exception e = expectThrows(Exception.class, () -> future.actionGet(30, TimeUnit.SECONDS));
        assertThat(e.getMessage(), containsString("failed to discover splits for external source"));
        assertEquals(1, calls.get());
    }

    /** Async discovery resolves every source when each one completes on another thread. */
    public void testAsyncDiscoveryResolvesEverySourceOnForkingExecutor() {
        int width = between(2, 10);
        AtomicLong calls = new AtomicLong();
        SplitDiscoveryResult fixed = new SplitDiscoveryResult(List.of(), 0, true, 0L);
        SplitProvider counting = context -> {
            calls.incrementAndGet();
            return fixed;
        };
        ExecutorService executor = Executors.newFixedThreadPool(1);
        try {
            PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
            SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
                widePlan(width),
                Map.of("parquet", testFactory(counting)),
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                List.of(),
                executor,
                future
            );
            PhysicalPlan resolved = future.actionGet(30, TimeUnit.SECONDS).plan();
            assertEquals(width, calls.get());
            assertThat(resolved.children(), hasSize(width));
            resolved.forEachDown(ExternalSourceExec.class, exec -> assertEquals(FileList.EMPTY, exec.fileList()));
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * A node whose children only partly change keeps every child, in order: the resolved source and the untouched
     * sibling alike.
     */
    public void testDiscoveryKeepsUnchangedSiblings() {
        ExternalSourceExec source = createExternalSourceExec(createFileList(3), "parquet");
        LocalSourceExec sibling = new LocalSourceExec(SRC, source.output(), EmptyLocalSupplier.EMPTY);
        MergeExec plan = new MergeExec(SRC, List.of(source, sibling), source.output(), MergeExec.Kind.UNION);
        SplitDiscoveryResult fixed = new SplitDiscoveryResult(List.of(), 0, true, 0L);
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(new FixedSplitProvider(fixed)));

        PhysicalPlan sync = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            plan,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        ).plan();
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            plan,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            future
        );
        PhysicalPlan async = future.actionGet(30, TimeUnit.SECONDS).plan();

        for (PhysicalPlan resolved : List.of(sync, async)) {
            List<PhysicalPlan> children = resolved.children();
            assertThat(children, hasSize(2));
            assertEquals(FileList.EMPTY, ((ExternalSourceExec) children.get(0)).fileList());
            assertSame(sibling, children.get(1));
        }
    }

    /** One source under {@code depth} {@link LimitExec}s. */
    private static PhysicalPlan deepPlan(int depth) {
        PhysicalPlan plan = createExternalSourceExec(createFileList(3), "parquet");
        for (int i = 0; i < depth; i++) {
            plan = new LimitExec(SRC, plan, new Literal(SRC, 10, DataType.INTEGER), null);
        }
        return plan;
    }

    /** {@code width} sources side by side under one {@link MergeExec}. */
    private static PhysicalPlan widePlan(int width) {
        List<PhysicalPlan> sources = new ArrayList<>(width);
        for (int i = 0; i < width; i++) {
            sources.add(createExternalSourceExec(createFileList(3), "parquet"));
        }
        return new MergeExec(SRC, sources, sources.get(0).output(), MergeExec.Kind.UNION);
    }

    /**
     * Runs async discovery inline over {@code plan} and returns the deepest stack seen by the provider and the stack depth
     * seen by the completion listener. Checks that every source was resolved.
     */
    private static int[] asyncDiscoveryStackDepths(PhysicalPlan plan) {
        int[] depths = new int[2];
        SplitDiscoveryResult fixed = new SplitDiscoveryResult(List.of(), 0, true, 0L);
        SplitProvider recordingDepth = context -> {
            depths[0] = Math.max(depths[0], stackDepth());
            return fixed;
        };
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            plan,
            Map.of("parquet", testFactory(recordingDepth)),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            ActionListener.runBefore(future, () -> depths[1] = stackDepth())
        );
        PhysicalPlan resolved = future.actionGet(30, TimeUnit.SECONDS).plan();
        resolved.forEachDown(ExternalSourceExec.class, exec -> assertEquals(FileList.EMPTY, exec.fileList()));
        return depths;
    }

    private static int stackDepth() {
        return StackWalker.getInstance().walk(frames -> (int) frames.count());
    }

    public void testSyncDiscoveryPreservesFoldedStatistics() {
        assertDiscoveryPreservesFoldedStatistics(false);
    }

    public void testAsyncDiscoveryPreservesFoldedStatistics() {
        assertDiscoveryPreservesFoldedStatistics(true);
    }

    private void assertDiscoveryPreservesFoldedStatistics(boolean async) {
        Map<String, Object> folded = Map.of(
            SourceStatisticsSerializer.STATS_ROW_COUNT,
            4L,
            SourceStatisticsSerializer.columnValueCountKey("x"),
            2L,
            SourceStatisticsSerializer.columnNullCountKey("x"),
            2L,
            SourceStatisticsSerializer.columnMinUnservableKey("x"),
            true,
            SourceStatisticsSerializer.columnMaxUnservableKey("x"),
            true
        );
        ExternalSourceExec exec = new ExternalSourceExec(
            SRC,
            "s3://bucket/data/*.parquet",
            "parquet",
            List.of(fieldAttr("x", DataType.DOUBLE)),
            Map.of(),
            folded,
            null,
            null
        ).withFileList(createFileList(2));
        RecordingSplitProvider recorder = new RecordingSplitProvider();
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(recorder));
        if (async) {
            PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
            SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
                exec,
                factories,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                List.of(),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                future
            );
            future.actionGet(30, TimeUnit.SECONDS);
        } else {
            SplitDiscoveryPhase.resolveExternalSplits(exec, factories);
        }
        assertNotNull(recorder.lastContext.metadata());
        assertEquals(folded, recorder.lastContext.metadata().sourceMetadata());
    }

    /**
     * Async {@link SplitDiscoveryPhase.Result} must keep {@code cpuNanos} from the provider.
     * The 4-arg Result constructor defaults CPU to 0 and would drop it from the query profile.
     */
    public void testAsyncDiscoveryForwardsCpuNanos() {
        FileList fileList = createFileList(1);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        FileSplit split = new FileSplit("parquet", StoragePath.of("s3://bucket/data/file0.parquet"), 0, 100, "parquet", Map.of(), Map.of());
        long cpuNanos = 42L;
        Map<String, ExternalSourceFactory> factories = Map.of(
            "parquet",
            testFactory(new FixedSplitProvider(new SplitDiscoveryResult(List.of(split), 1, false, cpuNanos)))
        );
        SplitDiscoveryPhase.Result sync = SplitDiscoveryPhase.resolveExternalSplitsWithStats(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            exec,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            future
        );
        SplitDiscoveryPhase.Result async = future.actionGet(30, TimeUnit.SECONDS);
        assertEquals(cpuNanos, sync.cpuNanos());
        assertEquals(cpuNanos, async.cpuNanos());
    }

    public void testEmptySplitsWithResumeKeepContinuation() {
        FileList fileList = createFileList(3);
        ExternalSourceExec exec = createExternalSourceExec(fileList, "parquet");
        SplitDiscoveryResult paged = SplitDiscoveryResult.EMPTY.withResume(new ListingResume("tok-2", 2, 0));
        Map<String, ExternalSourceFactory> factories = Map.of("parquet", testFactory(new FixedSplitProvider(paged)));

        PhysicalPlan result = SplitDiscoveryPhase.resolveExternalSplits(exec, factories);

        assertTrue(result instanceof ExternalSourceExec);
        ExternalSourceExec discovered = (ExternalSourceExec) result;
        assertTrue(discovered.splits().isEmpty());
        assertNotNull(discovered.listingContinuation());
        assertEquals("tok-2", discovered.listingContinuation().resume().token());
        assertEquals(fileList, discovered.fileList());
    }

    // -- helpers --

    private static FileList createFileList(int fileCount) {
        List<StorageEntry> entries = new ArrayList<>();
        for (int i = 0; i < fileCount; i++) {
            entries.add(new StorageEntry(StoragePath.of("s3://bucket/data/file" + i + ".parquet"), 100 * (i + 1), Instant.EPOCH));
        }
        return GlobExpander.fileListOf(entries, "s3://bucket/data/*.parquet");
    }

    private static ExternalSourceExec createExternalSourceExec(FileList fileList, String sourceType) {
        // Output carries a partition-like `year` and a `month` so tests can build a filter over the SAME attribute
        // instances (matching NameId), which is what the analyzer produces in a real plan and what
        // SplitDiscoveryPhase's NameId-binding guard requires.
        List<Attribute> attrs = List.of(
            fieldAttr("id", DataType.LONG),
            fieldAttr("name", DataType.KEYWORD),
            fieldAttr("year", DataType.INTEGER),
            fieldAttr("month", DataType.INTEGER)
        );
        return new ExternalSourceExec(SRC, "s3://bucket/data/*.parquet", sourceType, attrs, Map.of(), Map.of(), null, null).withFileList(
            fileList
        );
    }

    /** The output attribute named {@code name} on {@code exec} — used to build filters whose reference id matches the relation output. */
    private static Attribute outputAttr(ExternalSourceExec exec, String name) {
        return exec.output().stream().filter(a -> a.name().equals(name)).findFirst().orElseThrow();
    }

    private static List<String> schemaNames(SplitDiscoveryContext context) {
        return context.querySchema().attributes().stream().map(DatasetField::name).toList();
    }

    private static void discoverAsync(PhysicalPlan plan, Map<String, ExternalSourceFactory> factories) {
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            plan,
            factories,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            future
        );
        future.actionGet(30, TimeUnit.SECONDS);
    }

    private static Attribute fieldAttr(String name, DataType type) {
        return new FieldAttribute(SRC, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static ExternalSourceFactory testFactory(SplitProvider provider) {
        return new ExternalSourceFactory() {

            @Override
            public void validateConfig(String location, Map<String, Object> config) {
                throw new UnsupportedOperationException("test stub does not implement validation");
            }

            @Override
            public String type() {
                return "test";
            }

            @Override
            public boolean canHandle(String location) {
                return true;
            }

            @Override
            public SourceMetadata resolveMetadata(String location, Map<String, Object> config) {
                return null;
            }

            @Override
            public SplitProvider splitProvider() {
                return provider;
            }
        };
    }

    private static class RecordingSplitProvider implements SplitProvider {
        SplitDiscoveryContext lastContext;

        @Override
        public SplitDiscoveryResult discoverSplits(SplitDiscoveryContext context) {
            this.lastContext = context;
            return SplitDiscoveryResult.EMPTY;
        }
    }

    /** Returns a fixed {@link SplitDiscoveryResult}, so a test can pin the phase's reaction to a specific result. */
    private static class FixedSplitProvider implements SplitProvider {
        private final SplitDiscoveryResult result;

        FixedSplitProvider(SplitDiscoveryResult result) {
            this.result = result;
        }

        @Override
        public SplitDiscoveryResult discoverSplits(SplitDiscoveryContext context) {
            return result;
        }
    }
}
