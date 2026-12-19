/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.elasticsearch.compute.aggregation.AggregatorFunction;
import org.elasticsearch.compute.aggregation.AggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.CoalescedSplit;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownPredicates;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.SplitStats;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DependsOnlyOnDistinctValues;
import org.elasticsearch.xpack.esql.expression.function.aggregate.UnaryAggregateFunction;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier.SplitMatch;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.ToAggregator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Folds partition-column aggregates from the listing and footer row counts.
 * <p>
 * Ungrouped {@code MIN}/{@code MAX}/{@code COUNT_DISTINCT}/{@code VALUES} and {@code COUNT(*) BY} partition columns
 * never appear in file statistics. Each non-empty split contributes its path value; a zero row count
 * does not. {@code COUNT(*)} next to an ungrouped partition aggregate is the matched row count; on its
 * own it stays with the footer fold. Any data-column aggregate ({@code MIN(p), MAX(v)}) leaves the
 * whole query to the scan. Filters use {@link PartitionFilterClassification}, or
 * {@link SplitFilterClassifier} when no partition column is named. MISS splits are dropped even when
 * nothing folds. Only AMBIGUOUS splits are left to the scan, and a {@link CoalescedSplit} with any
 * AMBIGUOUS child is scanned whole.
 * <p>
 * The page is the data-node INITIAL intermediate state, built by the real aggregator so
 * {@code COUNT_DISTINCT} merges as a sketch and {@code MIN}/{@code MAX} use the scan's ordering.
 * Returns null to leave the scan in place. {@link AggregatorMode#SINGLE} is left to the scan on
 * purpose: an aggregate over an external source is always INITIAL in the data-node fragment
 * ({@code LocalMapper}).
 */
final class PartitionAggregateFold {

    private PartitionAggregateFold() {}

    /** True when the aggregate is a shape this fold answers. The caller skips work that only logs otherwise. */
    static boolean owns(AggregateExec aggregateExec, ExternalSourceExec externalExec, AttributeMap<Attribute> aliasReplacedBy) {
        return Shape.of(aggregateExec, externalExec, aliasReplacedBy) != null;
    }

    @Nullable
    static PhysicalPlan tryFold(
        AggregateExec aggregateExec,
        ExternalSourceExec externalExec,
        @Nullable Expression filter,
        boolean implicitNullsForAbsentColumn,
        AttributeMap<Attribute> aliasReplacedBy
    ) {
        if (aggregateExec.getMode() != AggregatorMode.INITIAL) {
            return null;
        }
        if (externalExec.matchInitialPage() != null || externalExec.splits().isEmpty()) {
            return null;
        }
        Shape shape = Shape.of(aggregateExec, externalExec, aliasReplacedBy);
        if (shape == null) {
            return null;
        }
        List<FileSplit> matched = new ArrayList<>();
        List<ExternalSplit> ambiguous = new ArrayList<>();
        SplitFilter splitFilter = SplitFilter.of(filter, externalExec.partitionColumnNames(), implicitNullsForAbsentColumn);
        if (classify(externalExec.splits(), splitFilter, matched, ambiguous) == false) {
            return null;
        }
        // Nothing folded, but some splits still need a scan. No page: an empty one attached on a later
        // pass would replace a MATCH page. Still forget the MISS splits, unless there were none.
        if (ambiguous.isEmpty() == false && matched.isEmpty()) {
            return ambiguous.size() == externalExec.splits().size()
                ? null
                : PushStatsToExternalSource.restrictSplits(aggregateExec, ambiguous);
        }

        Page page = shape.page(aggregateExec, matched);
        if (page == null) {
            return null;
        }
        if (ambiguous.isEmpty()) {
            return new LocalSourceExec(aggregateExec.source(), aggregateExec.intermediateAttributes(), LocalSupplier.of(page));
        }
        PhysicalPlan newChild = aggregateExec.child()
            .transformUp(ExternalSourceExec.class, e -> e.withSplits(List.copyOf(ambiguous)).withMatchInitialPage(LocalSupplier.of(page)));
        return aggregateExec.replaceChild(newChild);
    }

    private static boolean classify(
        List<? extends ExternalSplit> splits,
        SplitFilter filter,
        List<FileSplit> matched,
        List<ExternalSplit> ambiguous
    ) {
        for (var split : splits) {
            if (split instanceof CoalescedSplit coalesced) {
                List<FileSplit> group = new ArrayList<>();
                for (var child : coalesced.children()) {
                    if (child instanceof FileSplit file) {
                        SplitMatch decision = filter.decide(file);
                        if (decision == SplitMatch.AMBIGUOUS) {
                            ambiguous.add(coalesced);
                            group = null;
                            break;
                        }
                        if (decision == SplitMatch.MATCH) {
                            group.add(file);
                        }
                    } else {
                        return false;
                    }
                }
                if (group != null) {
                    matched.addAll(group);
                }
            } else if (split instanceof FileSplit file) {
                SplitMatch decision = filter.decide(file);
                if (decision == SplitMatch.MATCH) {
                    matched.add(file);
                } else if (decision == SplitMatch.AMBIGUOUS) {
                    ambiguous.add(file);
                }
            } else {
                return false;
            }
        }
        return true;
    }

    /**
     * The WHERE filter for one classification pass. A filter that names a partition column keeps its
     * original form, which is what the listing pruner evaluates; a data-only filter is rewritten once.
     */
    private record SplitFilter(
        @Nullable Expression filter,
        boolean byPartition,
        Set<String> partitionColumns,
        boolean implicitNulls,
        IdentityHashMap<Expression, ByteRunAutomaton> regexAutomata
    ) {
        static SplitFilter of(@Nullable Expression filter, Set<String> partitionColumns, boolean implicitNulls) {
            boolean byPartition = filter != null && PartitionFilterClassification.applies(filter, partitionColumns);
            Expression prepared = filter == null || byPartition ? filter : PushdownLiteralConversion.rewrite(filter);
            return new SplitFilter(prepared, byPartition, partitionColumns, implicitNulls, new IdentityHashMap<>());
        }

        SplitMatch decide(FileSplit file) {
            SplitStats stats = file.splitStats();
            if (stats != null && stats.rowCount() == 0) {
                return SplitMatch.MISS;
            }
            SplitMatch match = SplitMatch.MATCH;
            if (filter != null) {
                // A partition MISS needs no footer.
                match = byPartition
                    ? PartitionFilterClassification.classify(
                        filter,
                        stats,
                        file.partitionValues(),
                        partitionColumns,
                        implicitNulls,
                        regexAutomata
                    )
                    : SplitFilterClassifier.classifyRewritten(filter, stats, implicitNulls);
            }
            // Unknown row count: scan this split. Refusing the whole fold would also drop files that do have one.
            return match == SplitMatch.MATCH && (stats == null || stats.rowCount() < 0) ? SplitMatch.AMBIGUOUS : match;
        }
    }

    /** The Java type {@code VirtualColumnIterator} renders per column type. Any other pairing is not folded. */
    private static final Map<DataType, Class<?>> RENDERED = Map.of(
        DataType.INTEGER,
        Integer.class,
        DataType.LONG,
        Long.class,
        DataType.UNSIGNED_LONG,
        Long.class,
        DataType.DOUBLE,
        Double.class,
        DataType.BOOLEAN,
        Boolean.class,
        DataType.KEYWORD,
        BytesRef.class,
        DataType.TEXT,
        BytesRef.class
    );

    private static final Object UNRENDERABLE = new Object();

    /**
     * The split's value for {@code attr} as the scan renders it: null for a null partition, {@link BytesRef}
     * (the bytes {@code MIN}/{@code MAX} compare) for a keyword, or {@link #UNRENDERABLE}.
     */
    @Nullable
    private static Object value(FileSplit file, Attribute attr) {
        Object raw = file.partitionValues().get(attr.name());
        Object value = raw instanceof String text ? new BytesRef(text) : raw;
        Class<?> rendered = RENDERED.get(attr.dataType());
        return value == null || (rendered != null && rendered.isInstance(value)) ? value : UNRENDERABLE;
    }

    private static Block block(BlockFactory factory, DataType type, Iterable<Object> values, int size) {
        ElementType elementType = PlannerUtils.toElementType(type);
        try (Block.Builder builder = elementType.newBlockBuilder(size, factory)) {
            for (Object value : values) {
                BlockUtils.appendValue(builder, value, elementType);
            }
            return builder.build();
        }
    }

    /** Identity renames point at the source attribute. A computed alias is left as-is and then fails the id check. */
    private static Attribute resolve(Attribute attr, AttributeMap<Attribute> aliasReplacedBy) {
        return aliasReplacedBy == null ? attr : aliasReplacedBy.resolve(attr, attr);
    }

    private static boolean isPartition(ExternalSourceExec exec, Attribute attr) {
        return PushdownPredicates.isVirtualColumn(attr) == false
            && exec.partitionColumnNames().contains(attr.name())
            && exec.outputSet().contains(attr);
    }

    /** The aggregate shapes this fold owns. {@code null} means leave the query to the scan. */
    private record Shape(List<Attribute> groups, List<AggregateFunction> functions, AttributeMap<Attribute> aliasReplacedBy) {
        @Nullable
        static Shape of(AggregateExec agg, ExternalSourceExec exec, AttributeMap<Attribute> aliasReplacedBy) {
            if (exec.partitionColumnNames().isEmpty()) {
                return null;
            }
            List<Attribute> groups = new ArrayList<>();
            for (Expression group : agg.groupings()) {
                if (group instanceof Attribute attr) {
                    Attribute resolved = resolve(attr, aliasReplacedBy);
                    if (isPartition(exec, resolved)) {
                        groups.add(resolved);
                        continue;
                    }
                }
                return null;
            }
            boolean grouped = groups.isEmpty() == false;
            List<AggregateFunction> functions = new ArrayList<>();
            for (NamedExpression named : agg.aggregates()) {
                Expression child = named instanceof Alias alias ? alias.child() : named;
                if (child instanceof AggregateFunction function) {
                    if (accepts(function, grouped, exec, aliasReplacedBy) == false) {
                        return null;
                    }
                    functions.add(function);
                } else if (grouped == false || child instanceof Attribute == false) {
                    return null;
                }
            }
            // A lone ungrouped COUNT(*) is the footer fold's.
            if (functions.isEmpty() || (grouped == false && functions.stream().allMatch(Count.class::isInstance))) {
                return null;
            }
            return new Shape(groups, functions, aliasReplacedBy);
        }

        private static boolean accepts(
            AggregateFunction function,
            boolean grouped,
            ExternalSourceExec exec,
            AttributeMap<Attribute> aliasReplacedBy
        ) {
            if (function instanceof Count count) {
                return isCountStar(count);
            }
            // Each matched split gives its value once, which is enough only when repeats do not matter
            if (grouped == false
                && function instanceof DependsOnlyOnDistinctValues
                && function instanceof ToAggregator
                && function instanceof UnaryAggregateFunction unary) {
                return unary.field() instanceof Attribute attr && isPartition(exec, resolve(attr, aliasReplacedBy));
            }
            return false;
        }

        /** {@code COUNT(*)} and {@code COUNT} of a single non-null constant. {@code COUNT(null)} is not a row count. */
        private static boolean isCountStar(Count count) {
            return count.field() instanceof Literal literal && literal.value() != null && literal.value() instanceof List == false;
        }

        /** {@code null} when a value cannot be rendered, a row-count sum overflows, or the layout is not the aggregate's. */
        @Nullable
        Page page(AggregateExec agg, List<FileSplit> matched) {
            BlockFactory factory = PlannerUtils.NON_BREAKING_BLOCK_FACTORY;
            Block[] blocks = new Block[agg.intermediateAttributes().size()];
            boolean built = false;
            try {
                built = groups.isEmpty() ? ungrouped(factory, matched, blocks) : grouped(factory, matched, blocks);
                return built ? new Page(blocks) : null;
            } catch (ArithmeticException e) {
                return null;
            } finally {
                if (built == false) {
                    Releasables.close(blocks);
                }
            }
        }

        private boolean ungrouped(BlockFactory factory, List<FileSplit> matched, Block[] blocks) {
            DriverContext ctx = new DriverContext(factory.bigArrays(), factory, null);
            int offset = 0;
            for (AggregateFunction function : functions) {
                if (function instanceof Count) {
                    if (offset + 2 > blocks.length) {
                        return false;
                    }
                    long rows = 0;
                    for (FileSplit file : matched) {
                        rows = Math.addExact(rows, file.splitStats().rowCount());
                    }
                    blocks[offset++] = factory.newConstantLongBlockWith(rows, 1);
                    blocks[offset++] = factory.newConstantBooleanBlockWith(true, 1);
                    continue;
                }
                Attribute attr = resolve((Attribute) ((UnaryAggregateFunction) function).field(), aliasReplacedBy);
                List<Object> values = new ArrayList<>();
                for (FileSplit file : matched) {
                    Object value = value(file, attr);
                    if (value == UNRENDERABLE) {
                        return false;
                    }
                    if (value != null) {
                        values.add(value);
                    }
                }
                AggregatorFunctionSupplier supplier;
                try {
                    supplier = ((ToAggregator) function).supplier();
                } catch (EsqlIllegalArgumentException e) {
                    // UNSIGNED_LONG COUNT_DISTINCT has no aggregator.
                    return false;
                }
                // The real aggregator: COUNT_DISTINCT merges as a sketch and MIN/MAX use the scan's ordering.
                try (AggregatorFunction aggregator = supplier.aggregator(ctx, List.of(0))) {
                    if (offset + aggregator.intermediateBlockCount() > blocks.length) {
                        return false;
                    }
                    if (values.isEmpty() == false) {
                        try (
                            Block input = block(factory, attr.dataType(), values, values.size());
                            BooleanVector mask = factory.newConstantBooleanVector(true, values.size())
                        ) {
                            aggregator.addRawInput(new Page(input), mask);
                        }
                    }
                    aggregator.evaluateIntermediate(blocks, offset, ctx);
                    offset += aggregator.intermediateBlockCount();
                }
            }
            return offset == blocks.length;
        }

        /** Group keys, then {@code count} + {@code seen} per COUNT. List keys keep {@code -0.0} apart from {@code 0.0}, like the scan. */
        private boolean grouped(BlockFactory factory, List<FileSplit> matched, Block[] blocks) {
            if (groups.size() + functions.size() * 2 != blocks.length) {
                return false;
            }
            Map<List<Object>, Long> sums = new LinkedHashMap<>();
            for (FileSplit file : matched) {
                Object[] key = new Object[groups.size()];
                for (int g = 0; g < key.length; g++) {
                    key[g] = value(file, groups.get(g));
                    if (key[g] == UNRENDERABLE) {
                        return false;
                    }
                }
                sums.merge(Arrays.asList(key), file.splitStats().rowCount(), Math::addExact);
            }
            int n = sums.size();
            int b = 0;
            for (int g = 0; g < groups.size(); g++) {
                int column = g;
                blocks[b++] = block(
                    factory,
                    groups.get(g).dataType(),
                    () -> sums.keySet().stream().map(key -> key.get(column)).iterator(),
                    n
                );
            }
            for (int f = 0; f < functions.size(); f++) {
                blocks[b++] = block(factory, DataType.LONG, () -> sums.values().stream().<Object>map(count -> count).iterator(), n);
                blocks[b++] = factory.newConstantBooleanBlockWith(true, n);
            }
            return true;
        }
    }
}
