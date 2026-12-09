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
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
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
import org.elasticsearch.xpack.esql.datasources.FileSplitProvider;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownPredicates;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.SplitStats;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinct;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.function.aggregate.UnaryAggregateFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.ToAggregator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Folds partition-column aggregates from the listing and footer row counts.
 * <p>
 * Ungrouped {@code MIN}/{@code MAX}/{@code COUNT_DISTINCT} and {@code COUNT(*) BY} partition columns
 * never appear in file statistics. Each non-empty split contributes its path value; a zero row count
 * does not. Data-column filters use {@link SplitFilterClassifier}. Partition filters use
 * {@link FileSplitProvider#partitionFilterMatches}. Only AMBIGUOUS splits are left to the scan, and
 * a {@link CoalescedSplit} with any AMBIGUOUS child is scanned whole.
 * <p>
 * The page is the data-node INITIAL intermediate state, built by the real aggregator so
 * {@code COUNT_DISTINCT} merges as a sketch and {@code MIN}/{@code MAX} use the scan's ordering.
 * Returns null to leave the scan in place.
 */
final class PartitionAggregateFold {

    private PartitionAggregateFold() {}

    /**
     * True when every grouping is a partition attribute. Data-column groupings never fold, and the
     * caller returns before work that would log on that path.
     */
    static boolean onlyPartitionGroupings(
        AggregateExec aggregateExec,
        ExternalSourceExec externalExec,
        AttributeMap<Attribute> aliasReplacedBy
    ) {
        if (aggregateExec.groupings().isEmpty() || externalExec.partitionColumnNames().isEmpty()) {
            return false;
        }
        for (Expression group : aggregateExec.groupings()) {
            if (group instanceof Attribute attr && isPartition(externalExec, resolve(attr, aliasReplacedBy))) {
                continue;
            }
            return false;
        }
        return true;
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
        Expression rewritten = filter == null ? null : PushdownLiteralConversion.rewrite(filter);
        FilterParts parts = FilterParts.NONE;
        if (rewritten != null) {
            parts = FilterParts.split(rewritten, externalExec);
            if (parts == null) {
                return null;
            }
        }

        List<FileSplit> matched = new ArrayList<>();
        List<ExternalSplit> ambiguous = new ArrayList<>();
        FileSplitProvider.PartitionFilterCache partitionFilters = new FileSplitProvider.PartitionFilterCache();
        if (classify(externalExec.splits(), parts, implicitNullsForAbsentColumn, partitionFilters, matched, ambiguous) == false) {
            return null;
        }
        // Nothing folded, but some splits still need a scan: attaching an empty page on a later pass
        // would replace a MATCH page. Leave the scan alone.
        if (ambiguous.isEmpty() == false && matched.isEmpty()) {
            return null;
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
        FilterParts parts,
        boolean implicitNulls,
        FileSplitProvider.PartitionFilterCache partitionFilters,
        List<FileSplit> matched,
        List<ExternalSplit> ambiguous
    ) {
        for (var split : splits) {
            if (split instanceof CoalescedSplit coalesced) {
                List<FileSplit> group = new ArrayList<>();
                for (var child : coalesced.children()) {
                    if (child instanceof FileSplit file) {
                        Decision decision = decide(file, parts, implicitNulls, partitionFilters);
                        if (decision == Decision.AMBIGUOUS) {
                            ambiguous.add(coalesced);
                            group = null;
                            break;
                        }
                        if (decision == Decision.MATCH) {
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
                Decision decision = decide(file, parts, implicitNulls, partitionFilters);
                if (decision == Decision.MATCH) {
                    matched.add(file);
                } else if (decision == Decision.AMBIGUOUS) {
                    ambiguous.add(file);
                }
            } else {
                return false;
            }
        }
        return true;
    }

    private static Decision decide(
        FileSplit file,
        FilterParts parts,
        boolean implicitNulls,
        FileSplitProvider.PartitionFilterCache partitionFilters
    ) {
        SplitStats stats = file.splitStats();
        // Unknown row count: scan this split. Refusing the whole fold would also drop files that do have one.
        if (stats == null || stats.rowCount() < 0) {
            return Decision.AMBIGUOUS;
        }
        if (stats.rowCount() == 0) {
            return Decision.MISS;
        }
        if (parts == FilterParts.NONE) {
            return Decision.MATCH;
        }
        Map<String, Object> partitionValues = file.partitionValues() == null ? Map.of() : file.partitionValues();
        Boolean partition = parts.partition() == null
            ? Boolean.TRUE
            : FileSplitProvider.partitionFilterMatches(parts.partition(), partitionValues, partitionFilters);
        if (Boolean.FALSE.equals(partition)) {
            return Decision.MISS;
        }
        SplitFilterClassifier.SplitMatch data = parts.data() == null
            ? SplitFilterClassifier.SplitMatch.MATCH
            : SplitFilterClassifier.classifyRewritten(parts.data(), stats, implicitNulls);
        if (data == SplitFilterClassifier.SplitMatch.MISS) {
            return Decision.MISS;
        }
        if (partition == null || data == SplitFilterClassifier.SplitMatch.AMBIGUOUS) {
            return Decision.AMBIGUOUS;
        }
        return Decision.MATCH;
    }

    private enum Decision {
        MATCH,
        MISS,
        AMBIGUOUS
    }

    /**
     * A value the scan can render, or a refusal. {@code value} is null for a null partition.
     * Keyword values are {@link BytesRef}, the bytes {@code MIN}/{@code MAX} compare.
     */
    private record Decoded(boolean ok, @Nullable Object value) {
        static final Decoded FAIL = new Decoded(false, null);
        static final Decoded NULL = new Decoded(true, null);

        static Decoded of(DataType type, @Nullable Object raw) {
            if (raw == null) {
                return NULL;
            }
            return switch (type) {
                case INTEGER -> raw instanceof Integer ? new Decoded(true, raw) : FAIL;
                case LONG, UNSIGNED_LONG -> raw instanceof Long ? new Decoded(true, raw) : FAIL;
                case DOUBLE -> raw instanceof Double ? new Decoded(true, raw) : FAIL;
                case BOOLEAN -> raw instanceof Boolean ? new Decoded(true, raw) : FAIL;
                case KEYWORD, TEXT -> {
                    if (raw instanceof BytesRef bytes) {
                        yield new Decoded(true, bytes);
                    }
                    if (raw instanceof String text) {
                        yield new Decoded(true, new BytesRef(text));
                    }
                    yield FAIL;
                }
                // A type the listing does not store in the block the scan renders. Safe-miss.
                default -> FAIL;
            };
        }
    }

    private record FilterParts(@Nullable Expression partition, @Nullable Expression data) {
        static final FilterParts NONE = new FilterParts(null, null);

        /** {@code null} when one conjunct mixes a partition column with anything else. */
        @Nullable
        static FilterParts split(Expression filter, ExternalSourceExec exec) {
            List<Expression> partitionConjuncts = new ArrayList<>();
            List<Expression> dataConjuncts = new ArrayList<>();
            for (Expression conjunct : Predicates.splitAnd(filter)) {
                boolean partition = false;
                boolean other = false;
                for (Attribute attr : conjunct.references()) {
                    if (isPartition(exec, attr)) {
                        partition = true;
                    } else {
                        other = true;
                    }
                }
                if (partition && other) {
                    return null;
                }
                if (partition) {
                    partitionConjuncts.add(conjunct);
                } else {
                    dataConjuncts.add(conjunct);
                }
            }
            return new FilterParts(Predicates.combineAnd(partitionConjuncts), Predicates.combineAnd(dataConjuncts));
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
    private record Shape(
        boolean grouped,
        List<Attribute> groups,
        List<AggregateFunction> functions,
        AttributeMap<Attribute> aliasReplacedBy
    ) {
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
            if (functions.isEmpty()) {
                return null;
            }
            return new Shape(grouped, groups, functions, aliasReplacedBy);
        }

        private static boolean accepts(
            AggregateFunction function,
            boolean grouped,
            ExternalSourceExec exec,
            AttributeMap<Attribute> aliasReplacedBy
        ) {
            if (grouped) {
                return function instanceof Count count && isCountStar(count);
            }
            if (function instanceof Min || function instanceof Max || function instanceof CountDistinct) {
                return ((UnaryAggregateFunction) function).field() instanceof Attribute attr
                    && isPartition(exec, resolve(attr, aliasReplacedBy));
            }
            return false;
        }

        /** {@code COUNT(*)} and {@code COUNT} of a non-null constant. {@code COUNT(null)} is not a row count. */
        private static boolean isCountStar(Count count) {
            return count.field() instanceof Literal literal && literal.value() != null;
        }

        @Nullable
        Page page(AggregateExec agg, List<FileSplit> matched) {
            BlockFactory factory = PlannerUtils.NON_BREAKING_BLOCK_FACTORY;
            Page page = grouped ? groupedPage(factory, matched) : ungroupedPage(factory, matched);
            if (page != null && page.getBlockCount() != agg.intermediateAttributes().size()) {
                page.releaseBlocks();
                return null;
            }
            return page;
        }

        @Nullable
        private Page ungroupedPage(BlockFactory factory, List<FileSplit> matched) {
            DriverContext ctx = new DriverContext(factory.bigArrays(), factory, null);
            Block[] blocks = new Block[8];
            int offset = 0;
            try {
                for (AggregateFunction function : functions) {
                    Attribute attr = resolve((Attribute) ((UnaryAggregateFunction) function).field(), aliasReplacedBy);
                    List<Object> values = nonNullValues(matched, attr);
                    if (values == null) {
                        Releasables.close(blocks);
                        return null;
                    }
                    AggregatorFunction aggregator = ((ToAggregator) function).supplier().aggregator(ctx, List.of(0));
                    try (aggregator) {
                        if (values.isEmpty() == false) {
                            Block input = columnBlock(factory, attr.dataType(), values);
                            if (input == null) {
                                Releasables.close(blocks);
                                return null;
                            }
                            try (input; BooleanVector mask = factory.newConstantBooleanVector(true, input.getPositionCount())) {
                                aggregator.addRawInput(new Page(input), mask);
                            }
                        }
                        int width = aggregator.intermediateBlockCount();
                        if (offset + width > blocks.length) {
                            blocks = Arrays.copyOf(blocks, offset + width);
                        }
                        aggregator.evaluateIntermediate(blocks, offset, ctx);
                        offset += width;
                    }
                }
            } catch (EsqlIllegalArgumentException | IllegalArgumentException e) {
                Releasables.close(blocks);
                return null;
            } catch (RuntimeException e) {
                Releasables.close(blocks);
                throw e;
            }
            if (offset != blocks.length) {
                blocks = Arrays.copyOf(blocks, offset);
            }
            return new Page(blocks);
        }

        @Nullable
        private Page groupedPage(BlockFactory factory, List<FileSplit> matched) {
            Map<GroupKey, long[]> sums = new LinkedHashMap<>();
            for (FileSplit file : matched) {
                Object[] parts = new Object[groups.size()];
                for (int i = 0; i < groups.size(); i++) {
                    Decoded decoded = Decoded.of(groups.get(i).dataType(), value(file, groups.get(i)));
                    if (decoded.ok == false) {
                        return null;
                    }
                    parts[i] = decoded.value;
                }
                GroupKey key = new GroupKey(parts);
                long[] row = sums.get(key);
                if (row == null) {
                    row = new long[functions.size()];
                    sums.put(key, row);
                }
                long rows = file.splitStats().rowCount();
                for (int i = 0; i < row.length; i++) {
                    try {
                        row[i] = Math.addExact(row[i], rows);
                    } catch (ArithmeticException e) {
                        return null;
                    }
                }
            }
            int n = sums.size();
            int width = groups.size() + functions.size() * 2;
            Block[] blocks = new Block[width];
            int b = 0;
            try {
                for (int g = 0; g < groups.size(); g++) {
                    List<Object> column = new ArrayList<>(n);
                    for (GroupKey key : sums.keySet()) {
                        column.add(key.parts[g]);
                    }
                    blocks[b] = columnBlock(factory, groups.get(g).dataType(), column);
                    if (blocks[b] == null) {
                        Releasables.close(blocks);
                        return null;
                    }
                    b++;
                }
                for (int f = 0; f < functions.size(); f++) {
                    try (LongBlock.Builder counts = factory.newLongBlockBuilder(n)) {
                        for (GroupKey key : sums.keySet()) {
                            counts.appendLong(sums.get(key)[f]);
                        }
                        blocks[b++] = counts.build();
                    }
                    blocks[b++] = factory.newConstantBooleanBlockWith(true, n);
                }
            } catch (RuntimeException e) {
                Releasables.close(blocks);
                throw e;
            }
            return new Page(blocks);
        }
    }

    @Nullable
    private static List<Object> nonNullValues(List<FileSplit> matched, Attribute attr) {
        List<Object> values = new ArrayList<>();
        for (FileSplit file : matched) {
            Decoded decoded = Decoded.of(attr.dataType(), value(file, attr));
            if (decoded.ok == false) {
                return null;
            }
            if (decoded.value != null) {
                values.add(decoded.value);
            }
        }
        return values;
    }

    @Nullable
    private static Object value(FileSplit file, Attribute attr) {
        Map<String, Object> values = file.partitionValues();
        return values == null ? null : values.get(attr.name());
    }

    /** One block of already-decoded values. Null entries are null positions. {@code null} if the type has no arm. */
    @Nullable
    private static Block columnBlock(BlockFactory factory, DataType type, List<Object> values) {
        int n = values.size();
        return switch (type) {
            case INTEGER -> {
                try (IntBlock.Builder builder = factory.newIntBlockBuilder(n)) {
                    for (Object value : values) {
                        if (value == null) {
                            builder.appendNull();
                        } else {
                            builder.appendInt((Integer) value);
                        }
                    }
                    yield builder.build();
                }
            }
            case LONG, UNSIGNED_LONG -> {
                try (LongBlock.Builder builder = factory.newLongBlockBuilder(n)) {
                    for (Object value : values) {
                        if (value == null) {
                            builder.appendNull();
                        } else {
                            builder.appendLong((Long) value);
                        }
                    }
                    yield builder.build();
                }
            }
            case DOUBLE -> {
                try (DoubleBlock.Builder builder = factory.newDoubleBlockBuilder(n)) {
                    for (Object value : values) {
                        if (value == null) {
                            builder.appendNull();
                        } else {
                            builder.appendDouble((Double) value);
                        }
                    }
                    yield builder.build();
                }
            }
            case BOOLEAN -> {
                try (var builder = factory.newBooleanBlockBuilder(n)) {
                    for (Object value : values) {
                        if (value == null) {
                            builder.appendNull();
                        } else {
                            builder.appendBoolean((Boolean) value);
                        }
                    }
                    yield builder.build();
                }
            }
            case KEYWORD, TEXT -> {
                try (BytesRefBlock.Builder builder = factory.newBytesRefBlockBuilder(n)) {
                    for (Object value : values) {
                        if (value == null) {
                            builder.appendNull();
                        } else {
                            builder.appendBytesRef((BytesRef) value);
                        }
                    }
                    yield builder.build();
                }
            }
            default -> null;
        };
    }

    /** Group identity. Doubles keep {@code -0.0} distinct from {@code 0.0}, matching the scan. */
    private static final class GroupKey {
        private final Object[] parts;

        private GroupKey(Object[] parts) {
            this.parts = parts;
        }

        @Override
        public boolean equals(Object other) {
            if (other instanceof GroupKey key && parts.length == key.parts.length) {
                for (int i = 0; i < parts.length; i++) {
                    if (same(parts[i], key.parts[i]) == false) {
                        return false;
                    }
                }
                return true;
            }
            return false;
        }

        @Override
        public int hashCode() {
            int hash = 1;
            for (Object part : parts) {
                int partHash;
                if (part == null) {
                    partHash = 0;
                } else if (part instanceof Double d) {
                    partHash = Long.hashCode(Double.doubleToLongBits(d));
                } else if (part instanceof BytesRef bytes) {
                    partHash = bytes.hashCode();
                } else {
                    partHash = part.hashCode();
                }
                hash = 31 * hash + partHash;
            }
            return hash;
        }

        private static boolean same(Object left, Object right) {
            if (left instanceof Double l && right instanceof Double r) {
                return Double.doubleToLongBits(l) == Double.doubleToLongBits(r);
            }
            if (left instanceof BytesRef l && right instanceof BytesRef r) {
                return l.equals(r);
            }
            return Objects.equals(left, right);
        }
    }
}
