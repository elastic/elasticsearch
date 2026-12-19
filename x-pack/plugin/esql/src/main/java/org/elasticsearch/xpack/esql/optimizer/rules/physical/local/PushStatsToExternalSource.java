/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.common.Strings;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.PagedStatsFoldSpec;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownPredicates;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SplitStats;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Pushes ungrouped aggregate functions (COUNT, MIN, MAX) to external sources when the
 * required statistics are available in the file metadata. Replaces the AggregateExec +
 * ExternalSourceExec subtree with a LocalSourceExec containing pre-computed results.
 * <p>
 * Supports both SINGLE and INITIAL modes. In SINGLE mode the replacement produces final-value
 * blocks (one block per aggregate). In INITIAL mode the replacement produces intermediate-format
 * blocks matching {@link AggregateExec#intermediateAttributes()}: for each aggregate, a typed
 * value block followed by a {@code seen} boolean block.
 * <p>
 * Handles intermediate EvalExec (from EVAL), ProjectExec (from RENAME), and FilterExec
 * nodes between the aggregate and external source by resolving aliased attribute names
 * back to the original column names before metadata lookup, and by classifying filters
 * against per-split statistics when present.
 * <p>
 * Supports multi-split queries when per-split statistics are available in
 * {@link org.elasticsearch.xpack.esql.datasources.FileSplit#splitStats()}.
 * Statistics are merged across splits (sum row counts, min-of-mins, max-of-maxes).
 * Falls back to normal execution when a data-column split lacks stats. A partition MISS needs no
 * stats. A partition MATCH with no stats is scanned on its own; siblings that have stats still fold.
 * An empty or all-null matched column folds {@code MIN}/{@code MAX} as null.
 * <p>
 * Mixed MATCH + AMBIGUOUS splits in {@link AggregatorMode#INITIAL} keep the aggregate and scan
 * only AMBIGUOUS splits; MATCH stats become one extra INITIAL page into the existing gather sink
 * so FINAL still reduces across partitions. Per-aggregate {@code WHERE}, a pushed source LIMIT,
 * and a non-exhausted listing continuation refuse this fold. A {@code LimitExec} between the
 * aggregate and the source already fails {@link ExternalSourceAggregatePushdown#extractExternalSource}.
 * <p>
 * A filter subtree that only references partition columns is decided per split from
 * {@link org.elasticsearch.xpack.esql.datasources.FileSplit#partitionValues()}: MISS drops the split,
 * MATCH is treated as TRUE and the rest of the filter is classified as usual. A partition value of
 * null ({@code __HIVE_DEFAULT_PARTITION__}) makes a comparison UNKNOWN, which WHERE drops, so that
 * split is a MISS. A function of a partition column this matcher cannot decide leaves the split
 * AMBIGUOUS and the query scans it. {@code MIN}/{@code MAX}/{@code COUNT} of a partition column stay
 * unresolved here; {@link PartitionAggregateFold} runs first and takes the shapes it can answer.
 * <p>
 * Substitution from metadata statistics is skipped when scan-only predicates remain after
 * {@link PushFiltersToSource}. The gate is {@code filterCondition == null} (no remaining
 * {@code FilterExec} to classify — typical of a pure {@link FilterPushdownSupport.Pushability#YES}
 * push), any pushed expression that is not explicitly
 * {@link FilterPushdownSupport.Pushability#RECHECK} (YES conjuncts are dropped from the remainder;
 * {@link FilterPushdownSupport.Pushability#NO} / an un-overridden SPI default gives no coverage
 * guarantee), or any pushed expression absent from {@code rewrite(filterCondition)}. When every
 * pushed expression is RECHECK, covered by the rewritten remainder, and a {@code FilterExec}
 * remains, this rule classifies that filter against split stats — including matching-type
 * comparisons and converted mixed date/numeric leaves (pushed rewritten, remainder original).
 * <p>
 * Note: MIN/MAX pushdown uses values from file metadata. Temporal columns (DATE/TIMESTAMP/INT96)
 * are decoded to ESQL's epoch-millisecond representation at stat-publication time by the format
 * reader (see {@code ParquetColumnDecoding#decodeTemporalStat}), so the pushed values already match
 * the scan path.
 * <p>
 * {@link PartitionAggregateFold} answers MIN/MAX/COUNT_DISTINCT/VALUES of a partition column (with
 * {@code COUNT(*)} next to them), and {@code COUNT(*) BY} partition columns, from the listing values
 * and footer row counts. When nothing folds it still drops the MISS splits. That fold does not use
 * column statistics, so it is not gated on {@code canPushAggregates}.
 */
public class PushStatsToExternalSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    AggregateExec,
    LocalPhysicalOptimizerContext> {

    private static final Logger logger = LogManager.getLogger(PushStatsToExternalSource.class);

    @Override
    protected PhysicalPlan rule(AggregateExec aggregateExec, LocalPhysicalOptimizerContext ctx) {
        ExternalSourceAggregatePushdown.ExternalSourceInfo info = ExternalSourceAggregatePushdown.extractExternalSource(
            aggregateExec.child()
        );
        if (info == null) {
            return aggregateExec;
        }
        ExternalSourceExec externalExec = info.externalExec();
        AttributeMap<Attribute> aliasReplacedBy = info.aliasReplacedBy();
        Expression filterCondition = info.filterCondition();

        // Consulting the format's implicit-nulls declaration requires the registry. Honor the
        // ExternalOptimizerContext.NONE contract — treat a missing registry as "no information" and bail.
        // (A NONE context never carries an ExternalSourceExec today, but bailing keeps the rule and the
        // documented contract in lockstep.)
        FormatReaderRegistry formatReaderRegistry = ctx == null || ctx.external() == null ? null : ctx.external().formatReaderRegistry();
        if (formatReaderRegistry == null) {
            return aggregateExec;
        }
        FormatReader formatReader = formatReaderRegistry.findByName(externalExec.sourceType());
        if (formatReader == null || formatReader.aggregatePushdownSupport() == AggregatePushdownSupport.UNSUPPORTED) {
            return aggregateExec;
        }
        boolean implicitNullsForAbsentColumn = formatReader.aggregatePushdownSupport().appliesImplicitNullsForAbsentColumn();

        AggregatorMode mode = aggregateExec.getMode();
        if (mode != AggregatorMode.SINGLE && mode != AggregatorMode.INITIAL) {
            return aggregateExec;
        }

        // Footer COUNT is the whole split. A source LIMIT would make MATCH rowCount over-count.
        // LimitExec between STATS and the source already fails extractExternalSource (null above);
        // the live gate is a LIMIT pushed by PushLimitToExternalSource.
        if (externalExec.pushedLimit() != FormatReader.NO_LIMIT) {
            return aggregateExec;
        }

        // Stats describe the splits currently on the plan. A dynamic split source means later pages
        // arrive remotely from the coordinator broker, so folding on page 1 splits would under-count.
        if (ctx.external().hasDynamicSplitSource()) {
            return aggregateExec;
        }
        // A ListingContinuation means later pages exist locally, so folding at plan time would answer
        // COUNT/MIN/MAX from page 1 only. Instead, stamp eligibility for runtime footer-stats folding
        // in ExternalSliceQueue when strictly unfiltered ungrouped COUNT/MIN/MAX qualifies.
        if (externalExec.listingContinuation() != null) {
            return stampPagedStatsFoldIfEligible(aggregateExec, externalExec, aliasReplacedBy, filterCondition, mode, formatReader);
        }

        // Per-aggregate WHERE (COUNT(*) WHERE x) is not the query FilterExec. MATCH of a covering
        // range does not imply every row survives x. Bail before attaching a MATCH page.
        for (NamedExpression agg : aggregateExec.aggregates()) {
            Expression child = agg instanceof Alias alias ? alias.child() : agg;
            if (child instanceof AggregateFunction af && af.hasFilter()) {
                return aggregateExec;
            }
        }

        // Grouped stats fold only as a PartitionAggregateFold shape. Returning before the scan-only
        // check keeps every other grouped query from logging once per data node.
        if (aggregateExec.groupings().isEmpty() == false
            && PartitionAggregateFold.owns(aggregateExec, externalExec, aliasReplacedBy) == false) {
            return aggregateExec;
        }

        // Row counts describe whole splits before scan-time predicates. Bail unless every pushed
        // expression is RECHECK and a FilterExec remains to classify; otherwise fold would ignore
        // scan-only conjuncts.
        if (hasScanOnlyPushedPredicates(externalExec, filterCondition, formatReader)) {
            logger.info(
                () -> Strings.format(
                    "PushStatsToExternalSource: skipping stats substitution (source has scan-only pushed predicates)"
                        + " path=[{}] projections=[{}] type=[{}]",
                    externalExec.sourcePath(),
                    externalExec.pushedExpressions().size(),
                    externalExec.sourceType()
                )
            );
            return aggregateExec;
        }

        Expression filterForClassification = filterCondition;
        if (filterCondition != null && aliasReplacedBy.isEmpty() == false) {
            filterForClassification = filterCondition.transformDown(ReferenceAttribute.class, r -> aliasReplacedBy.resolve(r, r));
        }

        // Computed aliases have no footer statistics, even when they share a name with a source column.
        // After resolving identity aliases, require every reference to belong to the source by attribute id.
        if (filterForClassification != null && externalExec.outputSet().containsAll(filterForClassification.references()) == false) {
            return aggregateExec;
        }

        // A footer statistic never describes an engine-materialised column (MetadataAttribute or
        // VirtualAttribute). The scan path evaluates those against VirtualColumnIterator.
        if (filterForClassification != null && referencesVirtualColumn(filterForClassification)) {
            return aggregateExec;
        }

        // Partition MIN/MAX/COUNT_DISTINCT (with COUNT(*) next to them) and COUNT(*) BY read the listing
        // values and footer row counts. This runs before the ungrouped footer fold, which safe-misses
        // partition columns.
        PhysicalPlan partitionFold = PartitionAggregateFold.tryFold(
            aggregateExec,
            externalExec,
            filterForClassification,
            implicitNullsForAbsentColumn,
            aliasReplacedBy
        );
        if (partitionFold != null) {
            return partitionFold;
        }

        if (aggregateExec.groupings().isEmpty() == false) {
            return aggregateExec;
        }

        // Partition columns are not in the payload, but their value is constant per file and is classified
        // from the split inside resolveFilteredStats -- feeding them to SplitFilterClassifier would treat
        // an absent column as all-null.
        // Read the partition set from serialized sourceMetadata (not the coordinator-only fileList): on a data node
        // externalExec.fileList() is UNRESOLVED, so COUNT(partition_col) would otherwise fold to 0 there.
        Set<String> pathDerivedColumns = externalExec.partitionColumnNames();
        ExternalSourceAggregatePushdown.FilteredStats filteredStats = null;
        SplitStats stats;
        if (filterForClassification != null) {
            filteredStats = ExternalSourceAggregatePushdown.resolveFilteredStats(
                externalExec,
                filterForClassification,
                implicitNullsForAbsentColumn,
                pathDerivedColumns
            );
            if (filteredStats == null) {
                return aggregateExec;
            }
            stats = filteredStats.matchStats();
        } else {
            stats = externalExec.effectiveSplitStats();
        }
        if (stats == null) {
            return aggregateExec;
        }
        boolean hybrid = filteredStats != null && filteredStats.mixed();
        // Partition MISS splits are not in the ambiguous list. Drop them even when nothing folded:
        // no MATCH page, or SINGLE mode which cannot take an INITIAL match page.
        if (filteredStats != null && filteredStats.scanAmbiguousOnly()) {
            return restrictSplits(aggregateExec, filteredStats.ambiguous());
        }
        if (hybrid && mode != AggregatorMode.INITIAL) {
            if (filteredStats.partitionScoped()) {
                List<ExternalSplit> keep = new ArrayList<>(filteredStats.matchedSplits().size() + filteredStats.ambiguous().size());
                keep.addAll(filteredStats.matchedSplits());
                keep.addAll(filteredStats.ambiguous());
                return restrictSplits(aggregateExec, keep);
            }
            return aggregateExec;
        }
        List<? extends NamedExpression> aggregates = aggregateExec.aggregates();
        List<Expression> resolvedAggExprs = resolveAliasedAggregates(aggregates, aliasReplacedBy);
        if (resolvedAggExprs == null) {
            return aggregateExec;
        }

        // Consult the format's declared aggregate pushability before touching stats — each pushdown path (this
        // fold and ComputeService's split-discovery gate) gates on canPushAggregates so the two cannot diverge.
        // Gate on the ALIAS-RESOLVED functions so the type/virtual-column checks see the real columns. No
        // isEmpty() bail: canPushAggregates(List.of(), List.of()) is YES in every impl, preserving today's
        // empty/no-AggregateFunction behavior exactly.
        List<Expression> aggFunctions = ExternalSourceAggregatePushdown.extractAggregateFunctions(resolvedAggExprs);
        if (formatReader.aggregatePushdownSupport()
            .canPushAggregates(aggFunctions, List.of()) != AggregatePushdownSupport.Pushability.YES) {
            return aggregateExec;
        }

        List<Object> values = new ArrayList<>(aggregates.size());
        List<DataType> dataTypes = new ArrayList<>(aggregates.size());

        AttributeSet sourceOutput = externalExec.outputSet();
        for (Expression aggExpr : resolvedAggExprs) {
            // resolveFromStats looks columns up by name. A computed alias can reuse a source name
            // (EVAL age = COALESCE(age, 0)); identity-alias resolution does not rewrite it.
            if (referencesOutsideSource(aggExpr, sourceOutput)) {
                return aggregateExec;
            }
            Object value = ExternalSourceAggregatePushdown.resolveFromStats(
                aggExpr,
                stats,
                implicitNullsForAbsentColumn,
                pathDerivedColumns
            );
            if (value == null
                && ExternalSourceAggregatePushdown.noValuesExtremum(aggExpr, stats, pathDerivedColumns, sourceOutput) == false) {
                return aggregateExec;
            }
            values.add(value);
            dataTypes.add(aggExpr instanceof AggregateFunction af ? af.dataType() : DataType.LONG);
        }

        List<Attribute> outputAttrs;
        Block[] blocks;
        if (mode == AggregatorMode.SINGLE) {
            outputAttrs = new ArrayList<>(aggregates.size());
            for (NamedExpression agg : aggregates) {
                outputAttrs.add(agg.toAttribute());
            }
            blocks = ExternalSourceAggregatePushdown.buildFinalBlocks(values, dataTypes);
        } else {
            outputAttrs = aggregateExec.intermediateAttributes();
            blocks = ExternalSourceAggregatePushdown.buildIntermediateBlocks(values, dataTypes);
        }

        if (hybrid) {
            LocalSupplier matchPage = LocalSupplier.of(new Page(blocks));
            List<ExternalSplit> ambiguous = filteredStats.ambiguous();
            PhysicalPlan newChild = aggregateExec.child()
                .transformUp(ExternalSourceExec.class, e -> e.withSplits(ambiguous).withMatchInitialPage(matchPage));
            return aggregateExec.replaceChild(newChild);
        }

        return new LocalSourceExec(aggregateExec.source(), outputAttrs, LocalSupplier.of(new Page(blocks)));
    }

    private static List<Expression> resolveAliasedAggregates(
        List<? extends NamedExpression> aggregates,
        AttributeMap<Attribute> aliasReplacedBy
    ) {
        List<Expression> resolved = new ArrayList<>(aggregates.size());
        for (NamedExpression agg : aggregates) {
            if (agg instanceof Alias == false) {
                return null;
            }
            Expression aggExpr = ((Alias) agg).child();
            if (aliasReplacedBy.isEmpty() == false) {
                aggExpr = aggExpr.transformDown(ReferenceAttribute.class, r -> aliasReplacedBy.resolve(r, r));
            }
            resolved.add(aggExpr);
        }
        return resolved;
    }

    /**
     * Stamps {@link PagedStatsFoldSpec} on {@link ListingContinuation} when an ungrouped unfiltered
     * {@code COUNT}/{@code MIN}/{@code MAX} over a footer-capable paged continuation is eligible for
     * runtime folding in {@code ExternalSliceQueue}.
     */
    private static PhysicalPlan stampPagedStatsFoldIfEligible(
        AggregateExec aggregateExec,
        ExternalSourceExec externalExec,
        AttributeMap<Attribute> aliasReplacedBy,
        Expression filterCondition,
        AggregatorMode mode,
        FormatReader formatReader
    ) {
        ListingContinuation continuation = externalExec.listingContinuation();
        if (continuation == null
            || continuation.pagedStatsFoldSpec() != null
            || formatReader instanceof RangeAwareFormatReader == false
            || mode != AggregatorMode.INITIAL
            || filterCondition != null
            || aggregateExec.groupings().isEmpty() == false
            || hasScanOnlyPushedPredicates(externalExec, null, formatReader)) {
            return aggregateExec;
        }
        List<? extends NamedExpression> aggregates = aggregateExec.aggregates();
        if (aggregates.isEmpty()) {
            return aggregateExec;
        }
        List<Expression> resolvedAggExprs = resolveAliasedAggregates(aggregates, aliasReplacedBy);
        if (resolvedAggExprs == null) {
            return aggregateExec;
        }
        Set<String> pathDerivedColumns = externalExec.partitionColumnNames();
        AttributeSet sourceOutput = externalExec.outputSet();
        List<DataType> dataTypes = new ArrayList<>(resolvedAggExprs.size());
        for (Expression aggExpr : resolvedAggExprs) {
            if (aggExpr instanceof AggregateFunction af && af.hasFilter()) {
                return aggregateExec;
            }
            boolean supportedKind = (aggExpr instanceof Count c && c.parameters().isEmpty())
                || (aggExpr instanceof Min min && min.field() instanceof Attribute)
                || (aggExpr instanceof Max max && max.field() instanceof Attribute);
            if (supportedKind == false
                || referencesOutsideSource(aggExpr, sourceOutput)
                || referencesVirtualColumn(aggExpr)
                || referencesAnyColumn(aggExpr, pathDerivedColumns)) {
                return aggregateExec;
            }
            dataTypes.add(((AggregateFunction) aggExpr).dataType());
        }
        if (formatReader.aggregatePushdownSupport()
            .canPushAggregates(resolvedAggExprs, List.of()) != AggregatePushdownSupport.Pushability.YES) {
            return aggregateExec;
        }
        PagedStatsFoldSpec spec = new PagedStatsFoldSpec(
            resolvedAggExprs,
            dataTypes,
            formatReader.aggregatePushdownSupport().appliesImplicitNullsForAbsentColumn(),
            pathDerivedColumns,
            sourceOutput
        );
        PhysicalPlan newChild = aggregateExec.child()
            .transformUp(ExternalSourceExec.class, e -> e.withListingContinuation(continuation.withPagedStatsFoldSpec(spec)));
        return aggregateExec.replaceChild(newChild);
    }

    private static boolean referencesAnyColumn(Expression expr, Set<String> columnNames) {
        for (Attribute ref : expr.references()) {
            if (columnNames.contains(ref.name())) {
                return true;
            }
        }
        return false;
    }

    /** True when {@code expr} mentions an attribute that is not a column of the external source. */
    private static boolean referencesOutsideSource(Expression expr, AttributeSet sourceOutput) {
        for (Attribute attribute : expr.references()) {
            if (sourceOutput.contains(attribute) == false) {
                return true;
            }
        }
        return false;
    }

    /** Keep the aggregate and the filter; read only {@code splits}. */
    static PhysicalPlan restrictSplits(AggregateExec aggregateExec, List<ExternalSplit> splits) {
        PhysicalPlan newChild = aggregateExec.child().transformUp(ExternalSourceExec.class, e -> e.withSplits(splits));
        return aggregateExec.replaceChild(newChild);
    }

    /**
     * {@code true} when footer stats must not answer the aggregate because the reader still applies
     * predicates that {@code filterCondition} does not cover.
     * <ul>
     *   <li>No push → {@code false}.</li>
     *   <li>Push with {@code filterCondition == null} (no remaining {@code FilterExec}) → {@code true}.</li>
     *   <li>Opaque {@code pushedFilter} without {@code pushedExpressions} → {@code true}.</li>
     *   <li>Any pushed expression is not {@link FilterPushdownSupport.Pushability#RECHECK} →
     *       {@code true}. Require RECHECK explicitly: YES is dropped from the remainder;
     *       {@link FilterPushdownSupport.Pushability#NO} or an un-overridden {@code canPush} default
     *       gives no guarantee that {@code FilterExec} still holds the conjunct.</li>
     *   <li>Any pushed expression is absent from {@code rewrite(filterCondition)} (after
     *       {@link Predicates#splitAnd}) → {@code true}. Parquet/ORC keep RECHECK remainders as
     *       originals while pushing rewritten forms; rewriting the remainder must recover each
     *       pushed conjunct. Opaque {@code pushedFilter} is not inspected when expressions are
     *       present — it is assumed to be the translation of that list.</li>
     *   <li>Every pushed expression is RECHECK, covered by the rewritten remainder, and
     *       {@code FilterExec} remains → {@code false}.</li>
     * </ul>
     */
    static boolean hasScanOnlyPushedPredicates(ExternalSourceExec externalExec, Expression filterCondition, FormatReader formatReader) {
        boolean hasPushedExpressions = externalExec.pushedExpressions().isEmpty() == false;
        boolean hasPushedFilter = externalExec.pushedFilter() != null;
        if (hasPushedExpressions == false && hasPushedFilter == false) {
            return false;
        }
        if (filterCondition == null) {
            return true;
        }
        if (hasPushedExpressions == false) {
            // Opaque pushedFilter alone: cannot prove RECHECK coverage.
            return true;
        }
        FilterPushdownSupport support = formatReader.filterPushdownSupport();
        if (support == null) {
            return true;
        }
        // Rewrite once: mixed originals in FilterExec become the column-typed forms stored in pushedExpressions.
        List<Expression> coveredByFilter = Predicates.splitAnd(PushdownLiteralConversion.rewrite(filterCondition));
        for (Expression pushed : externalExec.pushedExpressions()) {
            // Require RECHECK explicitly. NO or an un-overridden default canPush gives no guarantee
            // that FilterExec still holds the conjunct.
            if (support.canPush(pushed) != FilterPushdownSupport.Pushability.RECHECK) {
                return true;
            }
            if (coveredByFilter.contains(pushed) == false) {
                return true;
            }
        }
        return false;
    }

    private static boolean referencesVirtualColumn(Expression expr) {
        return expr.references().stream().anyMatch(PushdownPredicates::isVirtualColumn);
    }
}
