/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.aggregate;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.compute.operator.SparklineGenerateEmptyBucketsOperator;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisVerificationAware;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.AggregateMetricDoubleNativeSupport;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.FunctionType;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.function.Signature;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceSparklineAggregate;

import java.io.IOException;
import java.util.List;
import java.util.Locale;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FIFTH;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FIRST;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FOURTH;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.THIRD;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isFoldable;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isNotNull;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isWholeNumber;

/**
 * Collects an aggregation as a <a href="https://en.wikipedia.org/wiki/Sparkline">sparkline</a>.
 * <p>
 *     Take this example:
 * </p>
 * {@snippet lang="esql" :
 * | STATS mbo=SPARKLINE(MAX(bytes_out), @timestamp, 10, "2025-01-01", "2025-01-10"),
 *         l1m=SPARKLINE(  AVG(load_1m), @timestamp, 10, "2025-01-01", "2025-01-10")
 *      BY hostname
 * }
 * <p>
 *     Which should render something like:
 * </p>
 * {@snippet lang="text" :
 * ┌────────────┬────────────┬────────────┐
 * │ mbo        │ l1m        │ hostname   │
 * ├────────────┼────────────┼────────────┤
 * │ ▁▂▄▇█▆▃▂▁▁ │ ▃▃▄▄▅▅▄▃▃▂ │ web-01     │
 * │ ▂▃▃▄▅▅▄▃▂▂ │ ▅▅▆▇█▇▆▅▄▃ │ web-02     │
 * │ ▁▁▂▂▂▃▃▂▂▁ │ ▂▂▃▄▅▆▅▄▃▂ │ db-primary │
 * └────────────┴────────────┴────────────┘
 * }
 * <p>
 *     Elasticsearch doesn't paint this picture. Instead, it returns a dense array:
 * </p>
 * {@snippet lang="text" :
 * ┌────────────────────────────────────────────────────────┬────────────────────────────────────────────────────┬────────────┐
 * │ mbo                                                    │ l1m                                                │ hostname   │
 * ├────────────────────────────────────────────────────────┼────────────────────────────────────────────────────┼────────────┤
 * │ [120, 340, 630, 4800, 9800, 5100, 1200, 340, 120, 100] │ [1.2, 1.3, 1.8, 2.1, 2.4, 2.7, 2.1, 1.5, 1.2, 0.9] │ web-01     │
 * │ [240, 380, 380,  490,  620,  620,  490, 380, 240, 240] │ [2.4, 2.4, 2.9, 3.4, 3.8, 3.4, 2.9, 2.4, 1.8, 1.2] │ web-02     │
 * │ [ 50,  50,  80,   80,   80,  120,  120,  80,  80,  50] │ [0.8, 0.8, 1.2, 1.6, 2.0, 2.4, 2.0, 1.6, 1.2, 0.8] │ db-primary │
 * └────────────────────────────────────────────────────────┴────────────────────────────────────────────────────┴────────────┘
 * }
 * <p>
 *     This is implemented as much as possible using standard bits of the compute engine
 *     and ESQL like the {@link Top} agg. See the {@link ReplaceSparklineAggregate} rule
 *     and {@link SparklineGenerateEmptyBucketsOperator} for special implementation bits.
 * </p>
 */
public class Sparkline extends AggregateFunction implements AggregateMetricDoubleNativeSupport, PostAnalysisVerificationAware {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "Sparkline",
        Sparkline::readFrom
    );
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(Sparkline.class)
        .quinary(Sparkline::new)
        .capabilities(
            "complex", // Fix for complex queries inside the agg inside the SPARKLINE
            "null_alongside", // Fix for null aggs (e.g. COUNT_DISTINCT(null)) paired with SPARKLINE
            "reject_mv", // Rejects multi-valued aggregates (TOP, SAMPLE, VALUES) as first argument
            "duplicate_surrogates", // Fix for surrogate aggs appearing both inside and outside SPARKLINE
            "nested", // Fix for more SPARKLINE nested in another expression
            "from_partial_null_keys", // Enable group-id tracking when FromPartial merges nullable keys
            "from_partial_empty_input", // Ungrouped FromPartial emits one row when SPARKLINE's companion aggs saw no input
            "inline_stats_foldable_agg", // Fix INLINE STATS with SPARKLINE and foldable companion agg (e.g. ABSENT(null))
            "companion_agg_named_timestamp", // Fix SPARKLINE for companion agg named `timestamp`
            "release_partial_state" // Fix breaker leak when SPARKLINE is combined with companion aggs like VALUES
        )
        .name("sparkline");

    @FunctionInfo(
        returnType = { "integer", "long", "double" },
        signatures = { @Signature(params = { "integer|long|double", "date", "integer", "date|STRING", "date|STRING" }, returnType = "$0") },
        briefSummary = "Computes y-axis values of a sparkline graph for an aggregation over time.",
        description = "The values representing the y-axis values of a sparkline graph for a given aggregation over a period of time.",
        type = FunctionType.AGGREGATE,
        preview = true,
        tsdbCompatible = false,
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "9.5.0") },
        examples = { @Example(file = "stats_sparkline", tag = "sparkline") }
    )
    public Sparkline(
        Source source,
        @Param(
            name = "aggregation",
            type = { "integer", "long", "double" },
            hint = @Param.Hint(kind = Param.Hint.Kind.AGGREGATION),
            description = "Aggregation that calculates the y-axis value of the sparkline graph for each datapoint."
        ) Expression field,
        @Param(name = "key", type = { "date" }, description = "Date expression from which to derive buckets.") Expression key,
        @Param(name = "buckets", type = { "integer" }, description = "Target number of buckets.") Expression buckets,
        @Param(
            name = "from",
            type = { "date", "keyword", "text" },
            description = "Start of the range. Can be a date or a date expressed as a string."
        ) Expression from,
        @Param(
            name = "to",
            type = { "date", "keyword", "text" },
            description = "End of the range. Can be a date or a date expressed as a string."
        ) Expression to
    ) {
        this(source, field, key, Literal.TRUE, NO_WINDOW, buckets, from, to);
    }

    public Sparkline(
        Source source,
        Expression field,
        Expression key,
        Expression filter,
        Expression window,
        Expression buckets,
        Expression from,
        Expression to
    ) {
        super(source, List.of(field, key), filter, window, List.of(buckets, from, to));
    }

    @Override
    protected Expression.TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new Expression.TypeResolution("Unresolved children");
        }

        TypeResolution fieldNullCheck = isNotNull(field(), sourceText(), FIRST);
        if (fieldNullCheck.unresolved()) {
            return fieldNullCheck;
        } else if (field() instanceof AggregateFunction == false) {
            return new TypeResolution(
                LoggerMessageFormat.format(
                    null,
                    "first argument of [{}] must be an aggregate function, found value [{}] type [{}]",
                    sourceText(),
                    field().sourceText(),
                    field().dataType().typeName()
                )
            );
        }

        TypeResolution resolution = isType(
            field(),
            dt -> dt == DataType.INTEGER || dt == DataType.LONG || dt == DataType.DOUBLE,
            sourceText(),
            FIRST,
            "integer or long or double"
        ).and(isNotNull(key(), sourceText(), SECOND))
            .and(isType(key(), dt -> dt == DataType.DATETIME, sourceText(), SECOND, "date"))
            .and(isNotNull(buckets(), sourceText(), THIRD))
            .and(isWholeNumber(buckets(), sourceText(), THIRD))
            .and(isFoldable(buckets(), sourceText(), THIRD))
            .and(isNotNull(from(), sourceText(), FOURTH))
            .and(
                isType(
                    from(),
                    dt -> dt == DataType.DATETIME || dt == DataType.KEYWORD || dt == DataType.TEXT,
                    sourceText(),
                    FOURTH,
                    "date or keyword or text"
                )
            )
            .and(isFoldable(from(), sourceText(), FOURTH))
            .and(isNotNull(to(), sourceText(), FIFTH))
            .and(
                isType(
                    to(),
                    dt -> dt == DataType.DATETIME || dt == DataType.KEYWORD || dt == DataType.TEXT,
                    sourceText(),
                    FIFTH,
                    "date or keyword or text"
                )
            )
            .and(isFoldable(to(), sourceText(), FIFTH));

        if (resolution.unresolved()) {
            return resolution;
        } else {
            return TypeResolution.TYPE_RESOLVED;
        }
    }

    @Override
    public void postAnalysisVerification(Failures failures) {
        if (field() instanceof Top || field() instanceof Sample || field() instanceof Values) {
            failures.add(
                new Failure(
                    this,
                    String.format(
                        Locale.ROOT,
                        "first argument of [%s] must be a single-valued aggregate function, found [%s]",
                        sourceText(),
                        field().sourceText()
                    )
                )
            );
        }
    }

    private static Sparkline readFrom(StreamInput in) throws IOException {
        // Legacy serialization format for backwards compatibility
        Source source = Source.readFrom((PlanStreamInput) in);
        Expression field = in.readNamedWriteable(Expression.class);
        Expression filter = in.readNamedWriteable(Expression.class);
        Expression window = readWindow(in);
        List<Expression> parameters = in.readNamedWriteableCollectionAsList(Expression.class);
        return new Sparkline(source, field, parameters.get(0), filter, window, parameters.get(1), parameters.get(2), parameters.get(3));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        // Legacy serialization format for backwards compatibility
        source().writeTo(out);
        out.writeNamedWriteable(field());
        out.writeNamedWriteable(filter());
        if (out.getTransportVersion().supports(WINDOW_INTERVAL)) {
            out.writeNamedWriteable(window());
        }
        out.writeNamedWriteableCollection(List.of(key(), buckets(), from(), to()));
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public DataType dataType() {
        return field().dataType();
    }

    @Override
    protected NodeInfo<Sparkline> info() {
        return NodeInfo.create(this, Sparkline::new, field(), key(), filter(), window(), buckets(), from(), to());
    }

    public Expression field() {
        return fields().get(0);
    }

    public Expression key() {
        return fields().get(1);
    }

    public Expression buckets() {
        return parameters().get(0);
    }

    public Expression from() {
        return parameters().get(1);
    }

    public Expression to() {
        return parameters().get(2);
    }

    @Override
    public Sparkline replaceChildren(List<Expression> newChildren) {
        return new Sparkline(
            source(),
            newChildren.get(0),
            newChildren.get(1),
            newChildren.get(2),
            newChildren.get(3),
            newChildren.get(4),
            newChildren.get(5),
            newChildren.get(6)
        );
    }

}
