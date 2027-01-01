/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.CoalescedSplit;
import org.elasticsearch.xpack.esql.datasources.ColumnStatTypeSupport;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.MergedSplitStats;
import org.elasticsearch.xpack.esql.datasources.SplitStats;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownPredicates;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Shared helpers for the aggregate pushdown rule ({@link PushStatsToExternalSource}) and the
 * split-discovery gate ({@code ComputeService.canSkipForAggregateOverExternal}) that extract an
 * {@link ExternalSourceExec} from the plan tree and resolve filtered metadata using
 * {@link SplitFilterClassifier}.
 */
public final class ExternalSourceAggregatePushdown {

    private ExternalSourceAggregatePushdown() {}

    /**
     * Whether a column-statistic lookup ({@code COUNT(col)}, {@code MIN}/{@code MAX}) cannot be served
     * from {@code stats} and must safe-miss to a re-scan.
     * <p>
     * The {@link org.elasticsearch.xpack.esql.datasources.spi.SplitStats} "implicit nulls" contract makes
     * an absent column key mean "all rows null" — true for footer formats (Parquet/ORC), which emit a stat
     * for every physically present column. Line-oriented text formats harvest per-column stats partially
     * (the {@code count}/{@code projected} scopes leave some present columns un-summarised), so for them an
     * absent key means "not harvested": applying the contract would serve {@code rowCount - rowCount = 0} for
     * {@code COUNT(col)} or a subset extremum for {@code MIN}/{@code MAX} over a column that may be entirely
     * non-null. When the format declares it does not apply implicit nulls
     * ({@code implicitNullsForAbsentColumn == false}, via
     * {@link org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport#appliesImplicitNullsForAbsentColumn()})
     * and the column was not observed ({@code stats.hasColumn(name) == false} —
     * {@link org.elasticsearch.xpack.esql.datasources.MergedSplitStats} requires every child to have observed
     * it), the lookup is unservable. Both the fold ({@link PushStatsToExternalSource}) and the
     * split-discovery gate (via {@link #canServeAllFromStats}) go through {@link #resolveFromStats}, which
     * gates on this so the invariant lives in one place.
     */
    static boolean columnStatUnservable(
        org.elasticsearch.xpack.esql.datasources.spi.SplitStats stats,
        String name,
        boolean implicitNullsForAbsentColumn
    ) {
        return implicitNullsForAbsentColumn == false && stats.hasColumn(name) == false;
    }

    /**
     * Unwraps the {@link AggregateFunction} operands of an ungrouped aggregate's output, dropping any
     * non-aggregate expressions (e.g. bare literals). This is the input every format's
     * {@link org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport#canPushAggregates}
     * type-gate consumes — shared by {@link PushStatsToExternalSource} (fold) and
     * {@code ComputeService.canSkipForAggregateOverExternal} (split-discovery gate) so both feed the
     * gate the same function list.
     */
    public static List<Expression> extractAggregateFunctions(List<? extends Expression> aggregates) {
        List<Expression> result = new ArrayList<>(aggregates.size());
        for (Expression agg : aggregates) {
            Expression toCheck = agg instanceof Alias alias ? alias.child() : agg;
            if (toCheck instanceof AggregateFunction) {
                result.add(toCheck);
            }
        }
        return result;
    }

    /**
     * Returns a cached MIN/MAX extremum if it can be served as {@code type} without loss, else {@code null}
     * (safe-miss). A harvest may legitimately hand a wider Java type than the column's ESQL type — an
     * IN-RANGE {@code Long} for an {@code INTEGER} column narrows exactly and {@code buildBlock} handles it.
     * But any value that is NOT an exact integer in range for an integral column — a fractional or
     * out-of-range {@code Double}, OR a {@code Long} beyond the target's range for an {@code INTEGER} column —
     * would be truncated/overflowed when {@code buildBlock} coerces it via {@code longValue()}/{@code intValue()}
     * (the divergent-inferred-type case where stripes were harvested under a wider type). Rather than serve
     * overflow garbage, safe-miss so a full scan answers. The integral set mirrors {@code buildBlock}'s
     * {@code intValue()}/{@code longValue()} coercion targets (its consumer), not the cache's harvest-time
     * coercion — each layer guards against its own type reference.
     */
    public static Object servableExtremum(Object value, DataType type) {
        if (value == null) {
            return null;
        }
        ColumnStatTypeSupport support = ColumnStatTypeSupport.of(type);
        if (support == null || support.blockKind() == null) {
            // A null support (or a support with no block kind — e.g. VERSION) has NO buildBlock arm: serving it
            // would hit buildBlock's throwing default, a crash on an otherwise-valid query (e.g. MIN(version),
            // whose pushdown gate has no type filter). Safe-miss instead so the aggregate re-scans and
            // answers correctly. INVARIANT: this servable set MUST equal buildBlock's arm set (both dispatch on
            // ColumnStatTypeSupport.of, so they cannot drift).
            return null;
        }
        return switch (support.blockKind()) {
            case INT -> exactIntegerInRange(value, Integer.MIN_VALUE, Integer.MAX_VALUE) ? value : null;
            case LONG -> exactIntegerInRange(value, Long.MIN_VALUE, Long.MAX_VALUE) ? value : null;
            // A shared file+config cache entry can be cross-pollinated by a sibling dataset that declares this column a
            // DIFFERENT type (the stats reconcile matches path+mtime+config only, never the declared type), so the value
            // here may not be this arm's harvested Java type (ColumnStatsAccumulator emits Boolean / Integer / Long /
            // Double / BytesRef). Serve only the representation buildBlock's matching arm can materialize without a crash
            // (BOOLEAN: parseBoolean(BytesRef.toString()=hex); BYTES_REF: toBytesRef((Number).toString()); DOUBLE:
            // (Number) cast) or a silent wrong answer; anything else safe-misses so the aggregate re-scans and is correct.
            // This gate cannot catch a foreign value of the SAME Java type on its own (a sibling column's Long min on
            // a LONG column, or a keyword min that is exactly this IP column's 16 bytes). That wrong-VALUE channel is
            // closed upstream now that the resolved read configuration is part of the stats identity: a harvest may
            // only enrich, and an entry may only serve, a read whose configuration matches, so a differently-declared
            // dataset's extremum no longer reaches this arm. This gate remains as the crash-safety net for the rails
            // that legitimately carry no read configuration -- the columnar readers, which harvest without stamping.
            case DOUBLE -> value instanceof Number ? value : null;
            case BOOLEAN -> value instanceof Boolean ? value : null;
            case BYTES_REF -> servableBytesRef(value, type);
        };
    }

    /**
     * A BYTES_REF extremum is servable only as the harvested representation for the column's type: a variable-length
     * {@link BytesRef} (or String) for KEYWORD/TEXT, or the fixed 16-byte {@code InetAddressPoint} encoding for IP (an
     * ES|QL IP block holds exactly 16 bytes, so an ascii keyword {@code BytesRef} cross-pollinated onto an IP column
     * would mis-decode at response rendering). A foreign {@link Number}/{@link Boolean} would be {@code toString()}'d
     * into a bogus keyword. Serve only a matching representation; anything else safe-misses (re-scan). The 16-byte gate
     * for IP is a representation check, not provenance: a foreign keyword min that is coincidentally 16 bytes still
     * serves and mis-decodes — that same-representation residual closes only with the declared-schema fingerprint.
     */
    private static Object servableBytesRef(Object value, DataType type) {
        if (type == DataType.IP) {
            return value instanceof BytesRef b && b.length == 16 ? value : null;
        }
        return value instanceof BytesRef || value instanceof String ? value : null;
    }

    /** True iff {@code value} is an exact integer in {@code [min, max]}; false for fractional, out-of-range, or non-numeric. */
    private static boolean exactIntegerInRange(Object value, long min, long max) {
        if (value instanceof Double || value instanceof Float) {
            double d = ((Number) value).doubleValue();
            if (Double.isFinite(d) == false) {
                return false;
            }
            long asLong = (long) d;
            return (double) asLong == d && asLong >= min && asLong <= max;
        }
        if (value instanceof Number n) {
            long l = n.longValue(); // Long / Integer / Short / Byte round-trip exactly through longValue()
            return l >= min && l <= max;
        }
        return false;
    }

    /**
     * Whether EVERY aggregate in {@code aggregates} would resolve from {@code stats} — the boolean twin of
     * {@link PushStatsToExternalSource}'s value-collecting loop. The split-discovery gate
     * ({@code ComputeService.canSkipSplitDiscovery}) must consult THIS check, not just the type-level
     * {@link org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport#canPushAggregates}: the two
     * previously diverged on per-column servability, so the gate would skip discovery (leaving a zero-split
     * scan) for an aggregate the fold then safe-missed, and the scan's un-pruned union_by_name mapping tripped
     * {@code SchemaAdaptingIterator}'s width guard (the union_by_name zero-split servability guard). Sharing {@code resolveFromStats}
     * with the fold guarantees "gate skips" implies "fold serves". The bail conditions here match
     * {@link PushStatsToExternalSource}'s value loop, except that the fold also accepts a null
     * {@code MIN}/{@code MAX} when the matched rows are empty or the column was observed all-null.
     * That extra accept replaces a scan with SQL null; it never makes this gate skip discovery.
     */
    public static boolean canServeAllFromStats(
        List<? extends NamedExpression> aggregates,
        org.elasticsearch.xpack.esql.datasources.spi.SplitStats stats,
        boolean implicitNullsForAbsentColumn,
        Set<String> pathDerivedColumns
    ) {
        for (NamedExpression agg : aggregates) {
            if (agg instanceof Alias == false) {
                return false;
            }
            if (resolveFromStats(((Alias) agg).child(), stats, implicitNullsForAbsentColumn, pathDerivedColumns) == null) {
                return false;
            }
        }
        return true;
    }

    /**
     * Resolves one aggregate function's value from split statistics, or {@code null} to safe-miss
     * (the aggregate re-scans). This is the ONE resolution used by both pushdown rules — the two used
     * to carry near-verbatim copies, which had already drifted: one guarded against virtual columns
     * ({@code _file.*} metadata, absent from column stats), the other did not. A virtual column
     * reaching the footer-format implicit-nulls contract would serve {@code COUNT(col) = rowCount -
     * rowCount = 0} — wrong data — so the shared resolution carries the union of both rules' guards.
     */
    public static Object resolveFromStats(
        Expression aggFunction,
        org.elasticsearch.xpack.esql.datasources.spi.SplitStats stats,
        boolean implicitNullsForAbsentColumn,
        Set<String> pathDerivedColumns
    ) {
        if (aggFunction instanceof Count count) {
            return resolveCount(count, stats, implicitNullsForAbsentColumn, pathDerivedColumns);
        } else if (aggFunction instanceof Min min) {
            return resolveMin(min, stats, implicitNullsForAbsentColumn, pathDerivedColumns);
        } else if (aggFunction instanceof Max max) {
            return resolveMax(max, stats, implicitNullsForAbsentColumn, pathDerivedColumns);
        }
        return null;
    }

    /**
     * Resolves {@code COUNT(*)} as the row count and {@code COUNT(col)} preferentially from the harvested
     * per-column value count (multivalue-correct: an NDJSON array {@code [a,b,c]} contributes 3), falling
     * back to {@code rowCount - columnNullCount} for footer formats that don't harvest a value count (their
     * columns are single-valued, and the {@link org.elasticsearch.xpack.esql.datasources.spi.SplitStats}
     * "implicit nulls" contract makes the subtraction exact across UNION_BY_NAME mixes). A return of
     * {@code -1} from {@code columnNullCount} signals the rare present-but-stats-less case: bail out.
     */
    private static Object resolveCount(
        Count count,
        org.elasticsearch.xpack.esql.datasources.spi.SplitStats stats,
        boolean implicitNullsForAbsentColumn,
        Set<String> pathDerivedColumns
    ) {
        if (count.hasFilter()) {
            return null;
        }
        Expression target = count.field();
        if (target.foldable()) {
            return stats.rowCount();
        }
        // Virtual columns ({@code _file.*}) are not present in the split's column stats; under the footer
        // implicit-nulls contract an absent column reads as all-null, which would serve COUNT(col) = 0.
        // Refuse here even if a format-level gate happens to let one through (defense in depth).
        if (target instanceof Attribute ref && PushdownPredicates.isVirtualColumn(ref) == false) {
            // Partition columns live in the directory path, not the file payload, so they are absent from every
            // file's column stats -> columnNullCount returns rowCount (implicit-nulls contract) -> COUNT(p) would
            // serve rowCount - rowCount = 0. Safe-miss so the scan's VirtualColumnIterator answers correctly.
            if (pathDerivedColumns.contains(ref.name())) {
                return null;
            }
            if (readsAsNull(ref)) {
                return 0L;
            }
            // For text formats under partial harvest an unobserved column means "not harvested," not
            // "all-null": serving rowCount - rowCount = 0 would be wrong. Safe-miss so the engine re-scans.
            if (columnStatUnservable(stats, ref.name(), implicitNullsForAbsentColumn)) {
                return null;
            }
            long vc = stats.columnValueCount(ref.name());
            if (vc >= 0) {
                return vc;
            }
            long nc = stats.columnNullCount(ref.name());
            if (nc >= 0) {
                return stats.rowCount() - nc;
            }
        }
        return null;
    }

    /**
     * Whether every row has null for {@code column}, whatever a file's statistics say. Files that disagree on what a column is
     * make it unsupported ({@code SchemaReconciliation}), and one of them can still have statistics for it as a typed value.
     */
    static boolean readsAsNull(Expression column) {
        return column.dataType() == DataType.UNSUPPORTED;
    }

    private static Object resolveMin(
        Min min,
        org.elasticsearch.xpack.esql.datasources.spi.SplitStats stats,
        boolean implicitNullsForAbsentColumn,
        Set<String> pathDerivedColumns
    ) {
        if (min.hasFilter()) {
            return null;
        }
        if (min.field() instanceof Attribute ref && PushdownPredicates.isVirtualColumn(ref) == false) {
            // MIN/MAX of a partition column already safe-miss (columnMin returns null for an absent column), but
            // guard explicitly so a future stats producer that starts emitting a partition-named column can't
            // serve a path-derived value from payload stats.
            if (pathDerivedColumns.contains(ref.name())) {
                return null;
            }
            // A partially-harvested column would serve a subset extremum (one file's range while a
            // sibling's is invisible). Safe-miss; MergedSplitStats requires every child to have observed
            // the column for hasColumn to be true.
            if (columnStatUnservable(stats, ref.name(), implicitNullsForAbsentColumn)) {
                return null;
            }
            return servableExtremum(stats.columnMin(ref.name()), ref.dataType());
        }
        return null;
    }

    private static Object resolveMax(
        Max max,
        org.elasticsearch.xpack.esql.datasources.spi.SplitStats stats,
        boolean implicitNullsForAbsentColumn,
        Set<String> pathDerivedColumns
    ) {
        if (max.hasFilter()) {
            return null;
        }
        if (max.field() instanceof Attribute ref && PushdownPredicates.isVirtualColumn(ref) == false) {
            if (pathDerivedColumns.contains(ref.name())) {
                return null;
            }
            if (columnStatUnservable(stats, ref.name(), implicitNullsForAbsentColumn)) {
                return null;
            }
            return servableExtremum(stats.columnMax(ref.name()), ref.dataType());
        }
        return null;
    }

    /**
     * {@code true} when {@code MIN}/{@code MAX} over {@code stats} is SQL null: the split has no rows, or the
     * column was observed and every value is null. An absent column on a non-empty split is not this case
     * (the stat may simply be unharvested). The field must be a source attribute: a computed alias can share
     * the column's name ({@code EVAL age = COALESCE(age, 0)}) and must not inherit its null count.
     * A null from {@code resolveFromStats} is otherwise "do not fold".
     */
    public static boolean noValuesExtremum(
        Expression aggExpr,
        org.elasticsearch.xpack.esql.datasources.spi.SplitStats stats,
        Set<String> pathDerivedColumns,
        AttributeSet sourceOutput
    ) {
        Expression field = switch (aggExpr) {
            case Min min -> min.field();
            case Max max -> max.field();
            default -> null;
        };
        if (field instanceof Attribute ref) {
            if (PushdownPredicates.isVirtualColumn(ref) || pathDerivedColumns.contains(ref.name())) {
                return false;
            }
            if (stats.rowCount() == 0) {
                return true;
            }
            // Identity, not name: EVAL age = COALESCE(age, 0) reuses the name and is not this column.
            if (sourceOutput.contains(ref) == false || stats.hasColumn(ref.name()) == false) {
                return false;
            }
            long nulls = stats.columnNullCount(ref.name());
            return nulls >= 0 && nulls == stats.rowCount();
        }
        return false;
    }

    /** One constant block per resolved value — the FINAL-mode substitution shape. */
    static Block[] buildFinalBlocks(List<Object> values, List<DataType> dataTypes) {
        var blockFactory = PlannerUtils.NON_BREAKING_BLOCK_FACTORY;
        Block[] blocks = new Block[values.size()];
        for (int i = 0; i < values.size(); i++) {
            blocks[i] = buildBlock(blockFactory, values.get(i), dataTypes.get(i));
        }
        return blocks;
    }

    /** Value + seen-flag block pairs — the INITIAL/intermediate-mode substitution shape. */
    public static Block[] buildIntermediateBlocks(List<Object> values, List<DataType> dataTypes) {
        var blockFactory = PlannerUtils.NON_BREAKING_BLOCK_FACTORY;
        Block[] blocks = new Block[values.size() * 2];
        for (int i = 0; i < values.size(); i++) {
            blocks[i * 2] = buildBlock(blockFactory, values.get(i), dataTypes.get(i));
            blocks[i * 2 + 1] = blockFactory.newConstantBooleanBlockWith(true, 1);
        }
        return blocks;
    }

    /**
     * Builds a single-value constant block, coercing the stat value to match the expected ESQL data
     * type. Format readers may return stats in wider Java types than the column's ESQL type; the
     * integral coercions here are exactly what {@link #servableExtremum} guards against lossy inputs.
     */
    static Block buildBlock(BlockFactory blockFactory, Object value, DataType dataType) {
        if (value == null) {
            return blockFactory.newConstantNullBlock(1);
        }
        ColumnStatTypeSupport support = ColumnStatTypeSupport.of(dataType);
        if (support == null || support.blockKind() == null) {
            // Fail loud rather than serve a silent NULL/long coercion for an unhandled type: every harvestable
            // type (TextAggregatePushdownSupport) must resolve to a StatBlockKind. A silent default is how
            // MIN/MAX(ip) once served NULL. servableExtremum gates on the same ColumnStatTypeSupport.of, so a
            // type reaching here without a block kind is a genuine invariant break.
            throw new IllegalStateException("buildBlock has no arm for pushed aggregate type [" + dataType + "]");
        }
        // Exhaustive over StatBlockKind (no default): adding a new StatBlockKind without a buildBlock arm is a
        // compile error, guaranteeing every servable type materializes into a block.
        return switch (support.blockKind()) {
            case INT -> blockFactory.newConstantIntBlockWith(((Number) value).intValue(), 1);
            // DATE_NANOS, like DATETIME, is a nanos/millis-since-epoch long — served as a constant long block;
            // the coordinator renders it per the column's resolved type.
            case LONG -> blockFactory.newConstantLongBlockWith(((Number) value).longValue(), 1);
            case DOUBLE -> blockFactory.newConstantDoubleBlockWith(((Number) value).doubleValue(), 1);
            case BOOLEAN -> blockFactory.newConstantBooleanBlockWith(
                value instanceof Boolean b ? b : Booleans.parseBoolean(value.toString()),
                1
            );
            // IP is harvested as its 16-byte InetAddressPoint encoding (ColumnStatsAccumulator maps
            // KEYWORD/TEXT/IP -> T_BYTESREF, whose byte-lex order matches IP address order), which is exactly
            // the representation an ES|QL IP block holds, so it round-trips through a constant BytesRef block.
            case BYTES_REF -> blockFactory.newConstantBytesRefBlockWith(toBytesRef(value), 1);
        };
    }

    private static BytesRef toBytesRef(Object value) {
        if (value instanceof BytesRef br) {
            return br;
        }
        if (value instanceof byte[] bytes) {
            return new BytesRef(bytes);
        }
        return new BytesRef(value.toString());
    }

    /**
     * Parsed result from the subtree below an {@code AggregateExec}: the external source,
     * any alias mapping from intermediate {@code EvalExec}/{@code ProjectExec} nodes, and
     * the filter condition from any intermediate {@code FilterExec}.
     */
    record ExternalSourceInfo(ExternalSourceExec externalExec, AttributeMap<Attribute> aliasReplacedBy, Expression filterCondition) {}

    /**
     * Light-weight projection of {@link #extractExternalSource(PhysicalPlan)} that returns just the
     * {@link ExternalSourceExec} (or {@code null}) for callers that don't need the alias map or filter
     * condition. Cross-package callers (the planner, other optimizer rules) use this so they share the
     * same set of recognized wrapper shapes — adding a new shape here automatically propagates.
     */
    public static ExternalSourceExec findExternalSource(PhysicalPlan child) {
        ExternalSourceInfo info = extractExternalSource(child);
        return info == null ? null : info.externalExec();
    }

    /**
     * Extracts the ExternalSourceExec and optional filter/alias information from the plan
     * subtree below an AggregateExec. Supports these patterns:
     * <ul>
     *   <li>{@code ExternalSourceExec}</li>
     *   <li>{@code EvalExec -> ExternalSourceExec}</li>
     *   <li>{@code ProjectExec -> ExternalSourceExec}</li>
     *   <li>{@code FilterExec -> ExternalSourceExec}</li>
     *   <li>{@code FilterExec -> EvalExec -> ExternalSourceExec}</li>
     *   <li>{@code FilterExec -> ProjectExec -> ExternalSourceExec}</li>
     * </ul>
     * Returns null if the subtree doesn't match any recognized pattern.
     */
    static ExternalSourceInfo extractExternalSource(PhysicalPlan child) {
        return extractExternalSource(child, false);
    }

    /**
     * Variant of {@link #extractExternalSource(PhysicalPlan)} for {@link PushStatsToExternalSource}
     * that retains {@link ExternalSourceExec} nodes carrying a {@code pushedFilter}: when
     * {@code PushFiltersToSource} pushes only {@code YES} predicates and drops {@code FilterExec},
     * {@link PushStatsToExternalSource#resolveExtraYesPushedPredicates} inspects
     * {@code pushedExpressions()} and folds when all pushed conjuncts are {@code YES} (or bails
     * when opaque/unverified).
     */
    static ExternalSourceInfo extractExternalSourceForStats(PhysicalPlan child) {
        return extractExternalSource(child, true);
    }

    private static ExternalSourceInfo extractExternalSource(PhysicalPlan child, boolean allowPushedFilter) {
        if (child instanceof ExternalSourceExec ext) {
            if (allowPushedFilter == false && ext.pushedFilter() != null) {
                return null;
            }
            return new ExternalSourceInfo(ext, AttributeMap.emptyAttributeMap(), null);
        }
        if (child instanceof EvalExec evalExec && evalExec.child() instanceof ExternalSourceExec ext) {
            if (allowPushedFilter == false && ext.pushedFilter() != null) {
                return null;
            }
            return new ExternalSourceInfo(ext, PushFiltersToSource.getAliasReplacedBy(evalExec), null);
        }
        if (child instanceof ProjectExec projectExec && projectExec.child() instanceof ExternalSourceExec ext) {
            if (allowPushedFilter == false && ext.pushedFilter() != null) {
                return null;
            }
            return new ExternalSourceInfo(ext, PushFiltersToSource.getAliasReplacedBy(projectExec), null);
        }
        if (child instanceof FilterExec filterExec) {
            PhysicalPlan filterChild = filterExec.child();
            if (filterChild instanceof ExternalSourceExec ext) {
                return new ExternalSourceInfo(ext, AttributeMap.emptyAttributeMap(), filterExec.condition());
            }
            if (filterChild instanceof EvalExec evalExec && evalExec.child() instanceof ExternalSourceExec ext) {
                return new ExternalSourceInfo(ext, PushFiltersToSource.getAliasReplacedBy(evalExec), filterExec.condition());
            }
            if (filterChild instanceof ProjectExec projectExec && projectExec.child() instanceof ExternalSourceExec ext) {
                return new ExternalSourceInfo(ext, PushFiltersToSource.getAliasReplacedBy(projectExec), filterExec.condition());
            }
        }
        return null;
    }

    /**
     * MATCH-merged stats plus the AMBIGUOUS splits that still need a scan. {@code matchStats} is
     * {@link SplitStats#EMPTY} when every classified split is MISS. {@code null} from
     * {@link #resolveFilteredStats} means abort: missing stats, one-split AMBIGUOUS, or
     * (when the filter does not reference a partition column) multi-split with no MATCH.
     * <p>
     * When the filter does reference a partition column, a MISS split is omitted from both lists.
     * {@link #scanAmbiguousOnly()} is that case with nothing to fold: scan {@code ambiguous} and
     * do not read the dropped splits. {@code matchedSplits} is the splits whose stats were folded.
     * A fully decided coalesced group contributes its MATCH children, not the parent, so SINGLE
     * mode (which cannot take an INITIAL match page) can scan those children and still drop MISS.
     */
    record FilteredStats(
        org.elasticsearch.xpack.esql.datasources.spi.SplitStats matchStats,
        List<ExternalSplit> ambiguous,
        List<ExternalSplit> matchedSplits,
        boolean partitionScoped
    ) {
        boolean mixed() {
            return matchStats != null && matchStats != SplitStats.EMPTY && ambiguous.isEmpty() == false;
        }

        /** Partition MISS splits were dropped and only AMBIGUOUS splits remain. No match page. */
        boolean scanAmbiguousOnly() {
            return partitionScoped && matchStats == SplitStats.EMPTY && ambiguous.isEmpty() == false;
        }

        static FilteredStats of(org.elasticsearch.xpack.esql.datasources.spi.SplitStats matchStats, List<ExternalSplit> ambiguous) {
            return new FilteredStats(matchStats, ambiguous, List.of(), false);
        }
    }

    /**
     * Resolves effective stats for splits filtered by the given condition. Evaluates
     * the filter against per-split statistics, classifying each split as MATCH, MISS, or
     * AMBIGUOUS. Returns merged MATCH stats plus the AMBIGUOUS list. Aborts ({@code null})
     * when a data-only split has no stats, or when a single non-coalesced split is AMBIGUOUS.
     * A partition-scoped split that lacks stats is scanned on its own instead.
     * <p>
     * Multi-split coalesced glue is classified per child: MATCH/MISS children fold as before;
     * if any child is AMBIGUOUS the whole {@link CoalescedSplit} is scanned and none of its
     * children are folded (folding a MATCH sibling while scanning the parent would double-count).
     * <p>
     * When a single split is present and has its own statistics, those are preferred over
     * file-level metadata to avoid misclassification when split stats differ from the whole.
     * <p>
     * Uses {@link ExternalSplit#splitStats()} on each split, which handles both
     * {@link org.elasticsearch.xpack.esql.datasources.FileSplit} and
     * {@link org.elasticsearch.xpack.esql.datasources.CoalescedSplit} transparently.
     */
    static FilteredStats resolveFilteredStats(
        ExternalSourceExec externalExec,
        Expression filterCondition,
        boolean implicitNullsForAbsentColumn,
        Set<String> partitionColumns
    ) {
        List<? extends ExternalSplit> splits = externalExec.splits();
        boolean byPartition = PartitionFilterClassification.applies(filterCondition, partitionColumns);
        // Partition subtrees stay on the original expression: rewrite can change a leaf the listing
        // pruner evaluates as-is. Data-only filters are rewritten once for every split.
        Expression rewrittenFilter = byPartition ? filterCondition : PushdownLiteralConversion.rewrite(filterCondition);
        IdentityHashMap<Expression, ByteRunAutomaton> regexAutomata = byPartition ? new IdentityHashMap<>() : null;

        // A lone coalesced unit has no partition map of its own. Classify its children, or a MISS
        // file inside it is scanned and a MATCH file is never folded.
        boolean loneCoalesced = byPartition && splits.size() == 1 && splits.getFirst() instanceof CoalescedSplit;
        if (splits.isEmpty() || (splits.size() == 1 && loneCoalesced == false)) {
            ExternalSplit only = splits.isEmpty() ? null : splits.getFirst();
            org.elasticsearch.xpack.esql.datasources.spi.SplitStats stats = null;
            Map<String, Object> sourceMetadata = externalExec.sourceMetadata();
            if (only != null) {
                stats = only.splitStats();
                if (stats == null && byPartition) {
                    // A partition MISS needs no footer. Anything else still needs numbers, or the
                    // same listing-metadata refusal as the data-only path.
                    SplitFilterClassifier.SplitMatch early = classifySplit(
                        rewrittenFilter,
                        null,
                        partitionValues(only),
                        implicitNullsForAbsentColumn,
                        partitionColumns,
                        regexAutomata,
                        true
                    );
                    if (early == SplitFilterClassifier.SplitMatch.MISS) {
                        return FilteredStats.of(SplitStats.EMPTY, List.of());
                    }
                    if (SplitStats.refuseListingFallback(only, sourceMetadata)) {
                        return null;
                    }
                    stats = SplitStats.sourceMetadataStatsIfComplete(sourceMetadata);
                } else if (stats == null) {
                    // Same grain as resolveEffectiveStats: listing metadata that covers more files
                    // than this assignment must not answer INITIAL COUNT on a data node (#161409).
                    if (SplitStats.refuseListingFallback(only, sourceMetadata)) {
                        return null;
                    }
                    stats = SplitStats.sourceMetadataStatsIfComplete(sourceMetadata);
                }
            } else {
                stats = SplitStats.sourceMetadataStatsIfComplete(sourceMetadata);
            }
            if (stats == null) {
                return null;
            }
            SplitFilterClassifier.SplitMatch result = classifySplit(
                rewrittenFilter,
                stats,
                partitionValues(only),
                implicitNullsForAbsentColumn,
                partitionColumns,
                regexAutomata,
                byPartition
            );
            if (result == null) {
                return null;
            }
            return switch (result) {
                case MATCH -> FilteredStats.of(stats, List.of());
                case MISS -> FilteredStats.of(SplitStats.EMPTY, List.of());
                case AMBIGUOUS -> null;
            };
        }

        List<org.elasticsearch.xpack.esql.datasources.spi.SplitStats> matchedStats = new ArrayList<>();
        List<ExternalSplit> matchedSplits = new ArrayList<>();
        List<ExternalSplit> ambiguous = new ArrayList<>();
        for (ExternalSplit split : splits) {
            if (split instanceof CoalescedSplit coalesced) {
                List<org.elasticsearch.xpack.esql.datasources.spi.SplitStats> groupMatch = new ArrayList<>();
                List<ExternalSplit> groupMatchSplits = new ArrayList<>();
                boolean groupAmbiguous = false;
                for (ExternalSplit child : coalesced.children()) {
                    SplitFilterClassifier.SplitMatch childResult = classifySplit(
                        rewrittenFilter,
                        child.splitStats(),
                        partitionValues(child),
                        implicitNullsForAbsentColumn,
                        partitionColumns,
                        regexAutomata,
                        byPartition
                    );
                    if (childResult == null) {
                        return null;
                    }
                    switch (childResult) {
                        case MATCH -> {
                            groupMatch.add(child.splitStats());
                            groupMatchSplits.add(child);
                        }
                        case MISS -> {
                        }
                        case AMBIGUOUS -> groupAmbiguous = true;
                    }
                }
                if (groupAmbiguous) {
                    // Keep the scheduling unit intact; folding a MATCH child and scanning the parent
                    // would count that child twice.
                    ambiguous.add(coalesced);
                } else {
                    matchedStats.addAll(groupMatch);
                    matchedSplits.addAll(groupMatchSplits);
                }
                continue;
            }
            SplitFilterClassifier.SplitMatch result = classifySplit(
                rewrittenFilter,
                split.splitStats(),
                partitionValues(split),
                implicitNullsForAbsentColumn,
                partitionColumns,
                regexAutomata,
                byPartition
            );
            if (result == null) {
                return null;
            }
            switch (result) {
                case MATCH -> {
                    matchedStats.add(split.splitStats());
                    matchedSplits.add(split);
                }
                case MISS -> {
                }
                case AMBIGUOUS -> ambiguous.add(split);
            }
        }

        if (matchedStats.isEmpty()) {
            if (ambiguous.isEmpty()) {
                return FilteredStats.of(SplitStats.EMPTY, List.of());
            }
            // Data-only: leave the plan alone. Partition MISS files are not in this list; scan the rest.
            return byPartition ? new FilteredStats(SplitStats.EMPTY, List.copyOf(ambiguous), List.of(), true) : null;
        }
        // Pure value-fold: matched splits' stats are already normalized to the reconciled type upstream.
        return new FilteredStats(
            new MergedSplitStats(matchedStats),
            List.copyOf(ambiguous),
            byPartition ? List.copyOf(matchedSplits) : List.of(),
            byPartition
        );
    }

    /**
     * {@code null} aborts the fold for a data-only filter whose split has no stats. A partition-scoped
     * filter never returns null from here: a MISS needs no stats, and a split that still needs them is
     * AMBIGUOUS so only that split is scanned. Partition subtrees are decided on the original expression;
     * data-only subtrees are rewritten inside {@link PartitionFilterClassification}.
     */
    private static SplitFilterClassifier.SplitMatch classifySplit(
        Expression filter,
        @Nullable org.elasticsearch.xpack.esql.datasources.spi.SplitStats stats,
        Map<String, Object> partitionValues,
        boolean implicitNullsForAbsentColumn,
        Set<String> partitionColumns,
        @Nullable IdentityHashMap<Expression, ByteRunAutomaton> regexAutomata,
        boolean byPartition
    ) {
        // A zero-row footer carries no column stats. Merged as a MATCH, it would make every column look unharvested.
        if (stats != null && stats.rowCount() == 0) {
            return SplitFilterClassifier.SplitMatch.MISS;
        }
        if (byPartition) {
            return PartitionFilterClassification.classify(
                filter,
                stats,
                partitionValues,
                partitionColumns,
                implicitNullsForAbsentColumn,
                regexAutomata
            );
        }
        if (stats == null) {
            return null;
        }
        return SplitFilterClassifier.classifyRewritten(filter, stats, implicitNullsForAbsentColumn);
    }

    /**
     * {@code null} when {@code split} is not a {@link FileSplit}. An empty map is a file whose retained
     * partition values were all null (explicit nulls are dropped from the serialized map).
     */
    @Nullable
    private static Map<String, Object> partitionValues(@Nullable ExternalSplit split) {
        if (split instanceof FileSplit file) {
            return file.partitionValues();
        }
        return null;
    }
}
