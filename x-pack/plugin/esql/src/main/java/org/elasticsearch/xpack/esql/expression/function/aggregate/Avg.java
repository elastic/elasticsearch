/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.aggregate;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.aggregation.AggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.AvgIntAggregatorFunctionSupplier;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.capabilities.NonFiniteSupport;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.SurrogateExpression;
import org.elasticsearch.xpack.esql.expression.function.AggregateMetricDoubleNativeSupport;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.FunctionType;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvAvg;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionDefinition;
import org.elasticsearch.xpack.esql.expression.unit.UnitAware;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.planner.ToAggregator;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.DEFAULT;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;
import static org.elasticsearch.xpack.esql.core.type.DataType.AGGREGATE_METRIC_DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.EXPONENTIAL_HISTOGRAM;

public class Avg extends UnaryAggregateFunction
    implements
        SurrogateExpression,
        ToAggregator,
        AggregateMetricDoubleNativeSupport,
        AnyNullIsNull,
        NonFiniteSupport,
        UnitAware.PreservesUnit {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(Expression.class, "Avg", Avg::new);
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(Avg.class).unary(Avg::new).name("avg");
    public static final PromqlFunctionDefinition PROMQL_DEFINITION = PromqlFunctionDefinition.def()
        // PromQL requires IEEE-754 semantics, so the across-series average preserves non-finite results.
        .acrossSeries((source, field) -> new Avg(source, field, true))
        .description("Calculates the average of the values across the input vector.")
        .example("avg(http_requests_total)")
        .stack(PromqlFunctionDefinition.STACK_PREVIEW_9_4_GA_9_5)
        .name("avg");
    private final Expression summationMode;

    /**
     * When {@code true}, the surrogate division preserves non-finite ({@code NaN}/{@code ±Inf}) results instead of
     * rejecting them to {@code null}. Set only by the PromQL translation; native ES|QL {@code AVG} uses the default
     * strict (finite-only) form.
     */
    private final boolean allowNonFinite;

    @FunctionInfo(
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA) },
        returnType = "double",
        briefSummary = "Returns the average of a numeric field.",
        description = "The average of a numeric field.",
        type = FunctionType.AGGREGATE,
        examples = {
            @Example(file = "stats", tag = "avg"),
            @Example(
                description = "The expression can use inline functions. For example, to calculate the average "
                    + "over a multivalued column, first use `MV_AVG` to average the multiple values per row, "
                    + "and use the result with the `AVG` function",
                file = "stats",
                tag = "docsStatsAvgNestedExpression"
            ),
            @Example(
                description = "`AVG` can also operate on `exponential_histogram` fields, "
                    + "computing the average of the values which were used to construct the histograms.",
                file = "exponential_histogram",
                tag = "avgExpHistoForDocs"
            ),
            @Example(
                description = "`AVG` can also operate on `tdigest` and casted `histogram` fields, "
                    + "computing the average of the values which were used to construct the digests.",
                file = "tdigest",
                tag = "avgTDigestForDocs"
            ) }
    )
    public Avg(
        Source source,
        @Param(
            name = "number",
            type = { "aggregate_metric_double", "exponential_histogram", "tdigest", "double", "integer", "long" },
            description = "Expression that outputs values to average."
        ) Expression field
    ) {
        this(source, field, false);
    }

    public Avg(Source source, Expression field, boolean allowNonFinite) {
        this(source, field, Literal.TRUE, NO_WINDOW, SummationMode.COMPENSATED_LITERAL, allowNonFinite);
    }

    public Avg(Source source, Expression field, Expression filter, Expression window, Expression summationMode) {
        this(source, field, filter, window, summationMode, false);
    }

    public Avg(Source source, Expression field, Expression filter, Expression window, Expression summationMode, boolean allowNonFinite) {
        super(source, field, filter, window, List.of(summationMode));
        this.summationMode = summationMode;
        this.allowNonFinite = allowNonFinite;
    }

    public Expression summationMode() {
        return summationMode;
    }

    @Override
    protected Expression.TypeResolution resolveType() {
        return isType(
            field(),
            dt -> (dt.isNumeric() && dt != DataType.UNSIGNED_LONG)
                || dt == AGGREGATE_METRIC_DOUBLE
                || dt == EXPONENTIAL_HISTOGRAM
                || dt == DataType.TDIGEST,
            sourceText(),
            DEFAULT,
            "aggregate_metric_double, exponential_histogram, tdigest or numeric except unsigned_long or counter types"
        );
    }

    private Avg(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteable(Expression.class),
            readWindow(in),
            readSummationMode(in),
            NonFiniteSupport.readNonFinite(in, NonFiniteSupport.ESQL_PROMQL_NON_FINITE_AVG)
        );
    }

    private static Expression readSummationMode(StreamInput in) throws IOException {
        List<Expression> parameters = in.readNamedWriteableCollectionAsList(Expression.class);
        return parameters.isEmpty() ? SummationMode.COMPENSATED_LITERAL : parameters.getFirst();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        writeNonFinite(out);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public TransportVersion nonFiniteTransportVersion() {
        return NonFiniteSupport.ESQL_PROMQL_NON_FINITE_AVG;
    }

    @Override
    public boolean allowNonFinite() {
        return allowNonFinite;
    }

    @Override
    public Expression toStrictVariant() {
        return new Avg(source(), field(), filter(), window(), summationMode, false);
    }

    @Override
    public DataType dataType() {
        return DataType.DOUBLE;
    }

    @Override
    protected NodeInfo<Avg> info() {
        return NodeInfo.create(this, Avg::new, field(), filter(), window(), summationMode, allowNonFinite);
    }

    @Override
    public Avg replaceChildren(List<Expression> newChildren) {
        return new Avg(source(), newChildren.get(0), newChildren.get(1), newChildren.get(2), newChildren.get(3), allowNonFinite);
    }

    /**
     * The surrogate that every node can run: it sums a {@code long} after converting it to a {@code double}.
     */
    @Override
    public Expression surrogate() {
        return surrogate(false);
    }

    /**
     * Like {@link #surrogate()}, but a {@code long} is summed as it is if all the nodes that run the query can do that, see
     * {@link Sum#ESQL_SUM_LONG_AS_DOUBLE}.
     */
    @Override
    public Expression surrogate(TransportVersion minTransportVersion) {
        return surrogate(minTransportVersion.supports(Sum.ESQL_SUM_LONG_AS_DOUBLE));
    }

    private Expression surrogate(boolean canSumLongAsDouble) {
        var s = source();
        var field = field();
        if (field.dataType() == EXPONENTIAL_HISTOGRAM || field.dataType() == DataType.TDIGEST) {
            return new Div(
                s,
                new Sum(s, field, filter(), window(), summationMode).surrogate(),
                new Count(s, field, filter(), window()).surrogate(),
                null,
                allowNonFinite
            );
        }
        if (field.dataType() == AGGREGATE_METRIC_DOUBLE) {
            return new Div(
                s,
                new Sum(s, field, filter(), window(), summationMode).surrogate(),
                Count.AggregateMetricDoubleSurrogate(this),
                null,
                allowNonFinite
            );
        }
        if (field.foldable()) {
            return new MvAvg(s, field);
        }
        if (hasIntAggregator()) {
            return null;
        }
        // Sum long inputs as doubles so the intermediate Sum cannot overflow.
        // Avg always returns double, and Sum(int) already accumulates as long (Which would require many big values to overflow),
        // so this is only necessary for long.
        Sum sum;
        if (field.dataType() != DataType.LONG) {
            sum = new Sum(s, field, filter(), window(), summationMode);
        } else if (canSumLongAsDouble && SummationMode.fromLiteral(summationMode) == SummationMode.COMPENSATED) {
            // The sum reads the longs itself, there is no pass over them to convert each one to a double.
            sum = new Sum(s, field, filter(), window(), summationMode, Sum.LONG_OVERFLOW_DOUBLE);
        } else {
            // Convert them up-front: either a node doesn't know how to sum longs as doubles, or the lossy sum was asked for.
            sum = new Sum(s, new ToDouble(s, field), filter(), window(), summationMode);
        }
        return new Div(s, sum, new Count(s, field, filter(), window()), dataType(), allowNonFinite);
    }

    private boolean hasIntAggregator() {
        return field().dataType() == DataType.INTEGER && hasWindow() == false;
    }

    @Override
    public AggregatorFunctionSupplier supplier() {
        if (hasIntAggregator()) {
            return new AvgIntAggregatorFunctionSupplier();
        }
        throw EsqlIllegalArgumentException.illegalDataType(field().dataType());
    }
}
