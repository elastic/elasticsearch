/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.aggregate;

import org.apache.lucene.util.IntroSorter;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.aggregation.AggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.CountDistinctExactBooleanAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.CountDistinctExactBytesRefAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.CountDistinctExactDoubleAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.CountDistinctExactIntAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.CountDistinctExactLongAggregatorFunctionSupplier;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.UnaryExpression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.expression.EsqlTypeResolutions;
import org.elasticsearch.xpack.esql.expression.SurrogateExpression;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.FunctionType;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCount;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvDedupe;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.unit.UnitAware;
import org.elasticsearch.xpack.esql.planner.ToAggregator;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static java.util.Collections.emptyList;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.DEFAULT;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;

/**
 * Exact distinct-count aggregation using a dedicated one-pass hash state.
 * Memory usage is proportional to the number of distinct {@code (group, value)} pairs;
 * exceeding the circuit breaker fails the query with a {@code CircuitBreakingException}
 * without falling back to an approximation.
 */
public class CountDistinctExact extends UnaryAggregateFunction implements ToAggregator, SurrogateExpression, UnitAware.Unitless {
    /** Marker version for nodes that understand {@link CountDistinctExact}. */
    public static final TransportVersion ESQL_COUNT_DISTINCT_EXACT = TransportVersion.fromName("esql_count_distinct_exact");
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "CountDistinctExact",
        CountDistinctExact::new
    );
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(CountDistinctExact.class)
        .unary(CountDistinctExact::new)
        .name("count_distinct_exact");

    private static final Map<DataType, Supplier<AggregatorFunctionSupplier>> SUPPLIERS = Map.ofEntries(
        Map.entry(DataType.BOOLEAN, CountDistinctExactBooleanAggregatorFunctionSupplier::new),
        Map.entry(DataType.INTEGER, CountDistinctExactIntAggregatorFunctionSupplier::new),
        Map.entry(DataType.LONG, CountDistinctExactLongAggregatorFunctionSupplier::new),
        Map.entry(DataType.UNSIGNED_LONG, CountDistinctExactLongAggregatorFunctionSupplier::new),
        Map.entry(DataType.DATETIME, CountDistinctExactLongAggregatorFunctionSupplier::new),
        Map.entry(DataType.DATE_NANOS, CountDistinctExactLongAggregatorFunctionSupplier::new),
        Map.entry(DataType.DOUBLE, CountDistinctExactDoubleAggregatorFunctionSupplier::new),
        Map.entry(DataType.KEYWORD, CountDistinctExactBytesRefAggregatorFunctionSupplier::new),
        Map.entry(DataType.IP, CountDistinctExactBytesRefAggregatorFunctionSupplier::new),
        Map.entry(DataType.VERSION, CountDistinctExactBytesRefAggregatorFunctionSupplier::new),
        Map.entry(DataType.TEXT, CountDistinctExactBytesRefAggregatorFunctionSupplier::new),
        Map.entry(DataType.FLATTENED, CountDistinctExactBytesRefAggregatorFunctionSupplier::new),
        Map.entry(DataType.GEOHASH, CountDistinctExactLongAggregatorFunctionSupplier::new),
        Map.entry(DataType.GEOTILE, CountDistinctExactLongAggregatorFunctionSupplier::new),
        Map.entry(DataType.GEOHEX, CountDistinctExactLongAggregatorFunctionSupplier::new)
    );

    @FunctionInfo(
        // Snapshot-only while the public surface is still open.
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW) },
        preview = true,
        returnType = "long",
        briefSummary = "Returns the exact number of distinct values.",
        description = "Returns the exact number of distinct non-null values. Memory usage is proportional to distinct cardinality.",
        examples = { @Example(file = "stats_count_distinct_exact", tag = "count_distinct_exact") },
        type = FunctionType.AGGREGATE
    )
    public CountDistinctExact(
        Source source,
        @Param(
            name = "field",
            type = {
                "boolean",
                "date",
                "date_nanos",
                "double",
                "flattened",
                "geohash",
                "geohex",
                "geotile",
                "integer",
                "ip",
                "keyword",
                "long",
                "text",
                "unsigned_long",
                "version" },
            description = "Column or literal for which to count the exact number of distinct values."
        ) Expression field
    ) {
        this(source, field, Literal.TRUE, NO_WINDOW);
    }

    public CountDistinctExact(Source source, Expression field, Expression filter, Expression window) {
        super(source, field, filter, window, emptyList());
    }

    private CountDistinctExact(StreamInput in) throws IOException {
        super(in);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<CountDistinctExact> info() {
        return NodeInfo.create(this, CountDistinctExact::new, field(), filter(), window());
    }

    @Override
    public CountDistinctExact replaceChildren(List<Expression> newChildren) {
        return new CountDistinctExact(source(), newChildren.get(0), newChildren.get(1), newChildren.get(2));
    }

    @Override
    public DataType dataType() {
        return DataType.LONG;
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }
        return EsqlTypeResolutions.isExact(field(), sourceText(), DEFAULT)
            .and(
                isType(
                    field(),
                    SUPPLIERS::containsKey,
                    sourceText(),
                    DEFAULT,
                    "any exact type except spatial points/shapes, ranges, dense_vector, _source, or counter/histogram/tdigest types"
                )
            );
    }

    @Override
    public AggregatorFunctionSupplier supplier() {
        DataType type = field().dataType();
        Supplier<AggregatorFunctionSupplier> supplier = SUPPLIERS.get(type);
        if (supplier == null) {
            throw EsqlIllegalArgumentException.illegalDataType(type);
        }
        return supplier.get();
    }

    @Override
    public Nullability nullable() {
        return Nullability.FALSE;
    }

    @Override
    public Expression surrogate() {
        Expression field = field();
        if (field.foldable() == false) {
            return null;
        }
        Source s = source();
        if (DataType.isNull(field.dataType())) {
            return new Literal(s, 0L, DataType.LONG);
        }
        // Carry filter() and window() so empty inputs and false filters return 0L.
        Count rowCount = new Count(s, Literal.keyword(s, StringUtils.WILDCARD), filter(), window());
        if (field.dataType() == DataType.DOUBLE) {
            // MV_DEDUPE compares doubles with ==/!=, collapsing -0.0/+0.0 and failing to dedupe NaN.
            // Defer folding until ConstantFolding so bit-equality dedup is charged to the query's FoldContext.
            return new Case(
                s,
                new GreaterThan(s, rowCount, new Literal(s, 0L, DataType.LONG)),
                List.of(new DistinctDoubleBitCount(s, field), new Literal(s, 0L, DataType.LONG))
            );
        }
        Expression distinctCount = new ToLong(
            s,
            new Coalesce(s, new MvCount(s, new MvDedupe(s, field)), List.of(new Literal(s, 0, DataType.INTEGER)))
        );
        return new Case(
            s,
            new GreaterThan(s, rowCount, new Literal(s, 0L, DataType.LONG)),
            List.of(distinctCount, new Literal(s, 0L, DataType.LONG))
        );
    }

    /**
     * Deferred foldable expression that counts distinct {@code DOUBLE} values by IEEE bit pattern
     * under {@code ConstantFolding}'s configured {@link FoldContext}.
     */
    public static final class DistinctDoubleBitCount extends UnaryExpression {
        public DistinctDoubleBitCount(Source source, Expression child) {
            super(source, child);
        }

        @Override
        protected UnaryExpression replaceChild(Expression newChild) {
            return new DistinctDoubleBitCount(source(), newChild);
        }

        @Override
        protected NodeInfo<? extends Expression> info() {
            return NodeInfo.create(this, DistinctDoubleBitCount::new, child());
        }

        @Override
        public DataType dataType() {
            return DataType.LONG;
        }

        @Override
        public Nullability nullable() {
            return Nullability.FALSE;
        }

        @Override
        public Object fold(FoldContext ctx) {
            return countDistinctDoubleBits(source(), child().fold(ctx), ctx);
        }

        @Override
        public String getWriteableName() {
            throw new UnsupportedOperationException("DistinctDoubleBitCount should not be serialized");
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            throw new UnsupportedOperationException("DistinctDoubleBitCount should not be serialized");
        }
    }

    private static long countDistinctDoubleBits(Source source, Object value, FoldContext ctx) {
        if (value == null) {
            return 0L;
        }
        if (value instanceof Double) {
            return 1L;
        }
        if (value instanceof Collection<?> values) {
            if (values.isEmpty()) {
                return 0L;
            }
            int size = values.size();
            long estimatedBytes;
            try {
                estimatedBytes = RamUsageEstimator.alignObjectSize(
                    Math.addExact(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER, Math.multiplyExact((long) size, Long.BYTES))
                );
            } catch (ArithmeticException e) {
                ctx.trackAllocation(source, Long.MAX_VALUE);
                throw e;
            }
            ctx.trackAllocation(source, estimatedBytes);
            try {
                long[] bits = new long[size];
                int count = 0;
                for (Object element : values) {
                    if (element != null) {
                        bits[count++] = Double.doubleToLongBits((Double) element);
                    }
                }
                if (count == 0) {
                    return 0L;
                }
                // Use Lucene's in-place IntroSorter so sorting allocates no auxiliary merge arrays.
                new LongArrayIntroSorter(bits).sort(0, count);
                long distinct = 1L;
                for (int i = 1; i < count; i++) {
                    if (bits[i] != bits[i - 1]) {
                        distinct++;
                    }
                }
                return distinct;
            } finally {
                ctx.trackAllocation(source, -estimatedBytes);
            }
        }
        throw new IllegalStateException("Unexpected folded DOUBLE literal value: " + value.getClass());
    }

    private static final class LongArrayIntroSorter extends IntroSorter {
        private final long[] values;
        private long pivot;

        LongArrayIntroSorter(long[] values) {
            this.values = values;
        }

        @Override
        protected void swap(int i, int j) {
            long tmp = values[i];
            values[i] = values[j];
            values[j] = tmp;
        }

        @Override
        protected int compare(int i, int j) {
            return Long.compare(values[i], values[j]);
        }

        @Override
        protected void setPivot(int i) {
            pivot = values[i];
        }

        @Override
        protected int comparePivot(int j) {
            return Long.compare(pivot, values[j]);
        }
    }
}
