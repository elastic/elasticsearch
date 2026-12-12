/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.date;

import org.elasticsearch.common.Rounding;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.ann.Fixed;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Reproducible;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.function.Signature;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlConfigurationFunction;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.time.Duration;
import java.time.Period;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.common.Rounding.RoundingConvention.UP;
import static org.elasticsearch.compute.ann.Fixed.Scope.THREAD_LOCAL;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FIRST;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;

public class DateTrunc extends EsqlConfigurationFunction implements AnyNullIsNull, Reproducible {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "DateTrunc",
        DateTrunc::new
    );
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(DateTrunc.class)
        .binaryConfig(DateTrunc::new)
        .name("date_trunc");

    @FunctionalInterface
    public interface DateTruncFactoryProvider {
        ExpressionEvaluator.Factory apply(Source source, ExpressionEvaluator.Factory lhs, Rounding.Prepared rounding, boolean timeSeries);
    }

    private static final Map<DataType, DateTruncFactoryProvider> evaluatorMap = Map.ofEntries(
        Map.entry(
            DATETIME,
            (source, lhs, rounding, timeSeries) -> new DateTruncDatetimeEvaluator.Factory(
                source,
                lhs,
                rounding,
                context -> new LastBucket(timeSeries)
            )
        ),
        Map.entry(
            DATE_NANOS,
            (source, lhs, rounding, timeSeries) -> new DateTruncDateNanosEvaluator.Factory(
                source,
                lhs,
                rounding,
                context -> new LastBucket(timeSeries)
            )
        )
    );
    private final Expression interval;
    private final Expression timestampField;

    @FunctionInfo(
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA) },
        returnType = { "date", "date_nanos" },
        signatures = { @Signature(params = { "date_period|time_duration", "date|date_nanos" }, returnType = "$1") },
        briefSummary = "Rounds down a date to the closest interval.",
        description = "Rounds down a date to the closest interval since epoch, which starts at `0001-01-01T00:00:00Z`.",
        examples = {
            @Example(file = "date_trunc", tag = "docsDateTrunc"),
            @Example(
                description = "Combine `DATE_TRUNC` with [`STATS`](/reference/query-languages/esql/commands/stats-by.md) "
                    + "to create date histograms. "
                    + "For example, the number of hires per year:",
                file = "date_trunc",
                tag = "docsDateTruncHistogram"
            ),
            @Example(description = "Or an hourly error rate:", file = "conditional", tag = "docsCaseHourlyErrorRate") }
    )
    public DateTrunc(
        Source source,
        // Need to replace the commas in the description here with semi-colon as there’s a bug in the CSV parser
        // used in the CSVTests and fixing it is not trivial
        @Param(
            name = "interval",
            type = { "date_period", "time_duration" },
            hint = @Param.Hint(kind = Param.Hint.Kind.CONSTANT),
            description = "Interval; [time span](/reference/query-languages/esql/esql-time-spans.md) (DATE_PERIOD or TIME_DURATION)."
        ) Expression interval,
        @Param(name = "date", type = { "date", "date_nanos" }, description = "Date expression") Expression field,
        Configuration configuration
    ) {
        super(source, List.of(interval, field), configuration);
        this.interval = interval;
        this.timestampField = field;
    }

    private DateTrunc(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteable(Expression.class),
            ((PlanStreamInput) in).configuration()
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(interval);
        out.writeNamedWriteable(timestampField);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public Expression interval() {
        return interval;
    }

    public Expression field() {
        return timestampField;
    }

    public ZoneId zoneId() {
        return QuerySettings.TIME_ZONE.get(configuration().resolvedSettings());
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }

        String operationName = sourceText();
        return isType(interval, DataType::isTemporalAmount, sourceText(), FIRST, "dateperiod", "timeduration").and(
            isType(timestampField, evaluatorMap::containsKey, operationName, SECOND, "date_nanos or datetime")
        );
    }

    public DataType dataType() {
        // Default to DATETIME in the case of nulls. This mimics the behavior before DATE_NANOS support
        return timestampField.dataType() == DataType.NULL ? DATETIME : timestampField.dataType();
    }

    @Evaluator(extraName = "Datetime")
    static long processDatetime(
        long fieldVal,
        @Fixed Rounding.Prepared rounding,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) LastBucket lastBucket
    ) {
        return lastBucket.round(rounding, fieldVal);
    }

    /**
     * A bucket that starts before 1970, such as the week of 1970-01-01, can't be represented in nanoseconds: this throws, and the
     * evaluator returns null with a warning.
     */
    @Evaluator(extraName = "DateNanos", warnExceptions = IllegalArgumentException.class)
    static long processDateNanos(
        long fieldVal,
        @Fixed Rounding.Prepared rounding,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) LastBucket lastBucket
    ) {
        // Currently, ES|QL doesn’t support rounding to sub-millisecond values, so it’s safe to cast before rounding.
        return DateUtils.toNanoSeconds(lastBucket.round(rounding, DateUtils.toMilliSeconds(fieldVal)));
    }

    /**
     * The bucket of the previous row. Rows sorted by time, like those of a time series, mostly fall into the bucket of the row
     * before, and checking that costs less than rounding, which may take time zone rules or calendar math. Every value strictly
     * between the floor and the ceiling of a bucket, and its key, round to the key when rounding down as well as up. One per
     * evaluator, as it changes from row to row.
     */
    static final class LastBucket {
        /**
         * Only below a time-series aggregation, where the rows of a series arrive sorted by time. Elsewhere a bucket may
         * change on every row, and checking the previous one makes every row wait for the row before.
         */
        private final boolean enabled;
        private long key;
        /** Empty until the first value: no value lies above {@code Long.MAX_VALUE}, and the key isn't a bucket's yet. */
        private long floor = Long.MAX_VALUE;
        private long ceiling = Long.MIN_VALUE;

        LastBucket(boolean enabled) {
            this.enabled = enabled;
        }

        long round(Rounding.Prepared rounding, long utcMillis) {
            if (enabled == false) {
                return rounding.round(utcMillis);
            }
            if ((utcMillis > floor && utcMillis < ceiling) || (utcMillis == key && floor <= key)) {
                return key;
            }
            long rounded = rounding.round(utcMillis);
            if (rounded == key) {
                // The same bucket twice in a row: its bounds are worth computing. A bucket per row, like a second of
                // one-second data, never gets here and costs one comparison more than rounding.
                floor = rounding.roundingFloor(rounded);
                ceiling = rounding.roundingCeiling(rounded);
            } else {
                key = rounded;
                floor = Long.MAX_VALUE;
                ceiling = Long.MIN_VALUE;
            }
            return rounded;
        }
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new DateTrunc(source(), newChildren.get(0), newChildren.get(1), configuration());
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, DateTrunc::new, children().get(0), children().get(1), configuration());
    }

    @Override
    public boolean foldable() {
        return interval.foldable() && timestampField.foldable();
    }

    /**
     * Fold an all-literal call without constructing a {@code DateTrunc} node. Listing runs
     * before ImplicitCasting, so KEYWORD ISO datetimes are parsed here. Returns {@code null}
     * when the call cannot be folded; does not call {@code dataType()} on unresolved children.
     * {@code source} is the unresolved call being replaced.
     */
    static Literal tryFoldLiterals(Source source, List<Expression> args, Configuration configuration) {
        Literal[] literals = DateFunctionLiterals.literalArgs(args, 2);
        if (literals == null) {
            return null;
        }
        Object interval = literals[0].value();
        // Quoted DATE_TRUNC("1 year", ...) is still KEYWORD/BytesRef until ImplicitCasting.
        // Listing does not parse string intervals; only parser-built Period/Duration literals fold.
        if (interval instanceof Period == false && interval instanceof Duration == false) {
            return null;
        }
        ZoneId zone = DateFunctionLiterals.zoneId(configuration);
        DateFunctionLiterals.ParsedDate parsed = DateFunctionLiterals.parseDateLiteral(literals[1], zone);
        if (parsed == null) {
            return null;
        }
        Rounding.Prepared rounding = createRounding(interval, zone, null, null);
        if (parsed.nanos()) {
            return new Literal(source, processDateNanos(parsed.epoch(), rounding, new LastBucket(false)), DATE_NANOS);
        }
        return new Literal(source, processDatetime(parsed.epoch(), rounding, new LastBucket(false)), DATETIME);
    }

    /**
     * Invert {@code DATE_TRUNC(interval, field) op literal} into field-vs-literal inequalities.
     * Interval must already be a foldable {@code Period}/{@code Duration} (quoted strings are
     * cast after analysis). Returns {@code null} to leave the comparison unchanged.
     */
    static Expression tryRewriteComparison(DateTrunc trunc, EsqlBinaryComparison cmp, FoldContext ctx) {
        Expression field = DateFunctionLiterals.datetimeField(trunc.field());
        if (field == null) {
            return null;
        }
        if (trunc.interval().foldable() == false) {
            return null;
        }
        Object interval = trunc.interval().fold(ctx);
        if (interval instanceof Period == false && interval instanceof Duration == false) {
            return null;
        }
        ZoneId zone = trunc.zoneId();
        Long literalEpoch = DateFunctionLiterals.foldDateToFieldEpoch(cmp.right(), field.dataType(), zone, ctx);
        if (literalEpoch == null) {
            return null;
        }
        Rounding.Prepared rounding = createRounding(interval, zone, null, null);
        if (field.dataType() == DATE_NANOS && rounding.round(0) < 0) {
            // The first date_nanos values truncate to null when their bucket starts before 1970, and no range on the field keeps
            // that null
            return null;
        }
        long literalMillis = DateFunctionLiterals.toMillis(literalEpoch, field.dataType());
        long startMillis = rounding.round(literalMillis);
        long nextMillis = rounding.nextRoundingValue(startMillis);
        long startEpoch = DateFunctionLiterals.toFieldEpoch(startMillis, field.dataType());
        long nextEpoch = DateFunctionLiterals.toFieldEpoch(nextMillis, field.dataType());
        return DateFunctionComparisonRewriter.rewriteComparisonBounds(
            cmp,
            field,
            DateFunctionComparisonRewriter.boundLiteral(cmp, startEpoch, field.dataType()),
            DateFunctionComparisonRewriter.boundLiteral(cmp, nextEpoch, field.dataType()),
            startEpoch == literalEpoch
        );
    }

    public static Rounding.Prepared createRounding(final Object interval, final ZoneId timeZone, Long min, Long max) {
        return createRounding(interval, timeZone, min, max, 0L, null);
    }

    public static Rounding.Prepared createRounding(
        final Object interval,
        final ZoneId timeZone,
        Long min,
        Long max,
        long offset,
        Rounding.RoundingConvention roundingConvention
    ) {
        if (interval instanceof Period period) {
            return createRounding(period, timeZone, min, max, offset, roundingConvention);
        } else if (interval instanceof Duration duration) {
            return createRounding(duration, timeZone, min, max, offset, roundingConvention);
        }
        throw new IllegalArgumentException("Time interval is not supported");
    }

    private static Rounding.Prepared createRounding(
        final Period period,
        final ZoneId timeZone,
        Long min,
        Long max,
        long offset,
        Rounding.RoundingConvention roundingConvention
    ) {
        // Zero or negative intervals are not supported
        if (period == null || period.isNegative() || period.isZero()) {
            throw new IllegalArgumentException("Zero or negative time interval is not supported");
        }

        long periods = period.getUnits().stream().filter(unit -> period.get(unit) != 0).count();
        if (periods != 1) {
            throw new IllegalArgumentException("Time interval with multiple periods is not supported");
        }

        final Rounding.Builder builder;
        boolean tryPrepareWithMinMax = true;
        if (period.getDays() == 1) {
            builder = new Rounding.Builder(Rounding.DateTimeUnit.DAY_OF_MONTH);
        } else if (period.getDays() == 7) {
            // java.time.Period does not have a WEEKLY period, so a period of 7 days
            // returns a weekly builder
            builder = new Rounding.Builder(Rounding.DateTimeUnit.WEEK_OF_WEEKYEAR);
        } else if (period.getDays() > 1) {
            // A fixed interval, exactly like the equivalent duration in hours, so it can be prepared with min/max as durations are.
            builder = new Rounding.Builder(new TimeValue(period.getDays(), TimeUnit.DAYS));
        } else if (period.getMonths() == 3) {
            // java.time.Period does not have a QUARTERLY period, so a period of 3 months
            // returns a quarterly builder
            builder = new Rounding.Builder(Rounding.DateTimeUnit.QUARTER_OF_YEAR);
        } else if (period.getMonths() == 1) {
            builder = new Rounding.Builder(Rounding.DateTimeUnit.MONTH_OF_YEAR);
        } else if (period.getMonths() > 0) {
            builder = new Rounding.Builder(Rounding.DateTimeUnit.MONTHS_OF_YEAR, period.getMonths());
            tryPrepareWithMinMax = false;
        } else if (period.getYears() == 1) {
            builder = new Rounding.Builder(Rounding.DateTimeUnit.YEAR_OF_CENTURY);
        } else if (period.getYears() > 0) {
            builder = new Rounding.Builder(Rounding.DateTimeUnit.YEARS_OF_CENTURY, period.getYears());
            tryPrepareWithMinMax = false;
        } else {
            throw new IllegalArgumentException("Time interval is not supported");
        }

        builder.timeZone(timeZone);
        builder.offset(offset);

        Rounding rounding = builder.build();
        if (UP.equals(roundingConvention)) {
            rounding = Rounding.ToUpperRounding.createRounding(rounding);
        }

        if (min != null && max != null && tryPrepareWithMinMax) {
            // Multiple quantities calendar interval - month/quarter/year is not supported by PreparedRounding.maybeUseArray,
            // which is called by prepare(min, max), as it may hit an assert. Call prepare(min, max) only for single calendar interval
            // and for multiple days, which are a fixed interval rather than a calendar one.
            return rounding.prepare(min, max);
        }
        return rounding.prepareForUnknown();
    }

    private static Rounding.Prepared createRounding(
        final Duration duration,
        final ZoneId timeZone,
        Long min,
        Long max,
        long offset,
        Rounding.RoundingConvention roundingConvention
    ) {
        // Zero or negative intervals are not supported
        if (duration == null || duration.isNegative() || duration.isZero()) {
            throw new IllegalArgumentException("Zero or negative time interval is not supported");
        }

        Rounding rounding;
        final Rounding.Builder builder = new Rounding.Builder(TimeValue.timeValueMillis(duration.toMillis()));
        builder.timeZone(timeZone);
        builder.offset(offset);
        rounding = builder.build();

        if (UP.equals(roundingConvention)) {
            rounding = Rounding.ToUpperRounding.createRounding(rounding);
        }

        if (min != null && max != null) {
            return rounding.prepare(min, max);
        }
        return rounding.prepareForUnknown();
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        var fieldEvaluator = toEvaluator.apply(timestampField);
        if (interval.foldable() == false) {
            throw new IllegalArgumentException("Function [" + sourceText() + "] has invalid interval [" + interval.sourceText() + "].");
        }
        Object foldedInterval;
        try {
            foldedInterval = interval.fold(toEvaluator.foldCtx());
            if (foldedInterval == null) {
                throw new IllegalArgumentException("Interval cannot not be null");
            }
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                "Function [" + sourceText() + "] has invalid interval [" + interval.sourceText() + "]. " + e.getMessage()
            );
        }
        return evaluator(
            dataType(),
            source(),
            fieldEvaluator,
            createRounding(foldedInterval, zoneId(), null, null),
            toEvaluator.timeSeries()
        );
    }

    public static ExpressionEvaluator.Factory evaluator(
        DataType forType,
        Source source,
        ExpressionEvaluator.Factory fieldEvaluator,
        Rounding.Prepared rounding,
        boolean timeSeries
    ) {
        return evaluatorMap.get(forType).apply(source, fieldEvaluator, rounding, timeSeries);
    }

    public Bucket timeBucketSpecRef() {
        return new Bucket(source(), field(), interval(), null, null, null, configuration());
    }
}
