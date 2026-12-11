/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.date;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.ann.Fixed;
import org.elasticsearch.compute.expression.ConstantEvaluators;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.TypeResolutions;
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
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlConfigurationFunction;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.time.temporal.IsoFields;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.ToLongBiFunction;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FIRST;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.THIRD;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isString;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataTypeConverter.safeToInt;

/**
 * Subtract the second argument from the third argument and return their difference
 * in multiples of the unit specified in the first argument.
 * If the second argument (start) is greater than the third argument (end), then negative values are returned.
 */
public class DateDiff extends EsqlConfigurationFunction implements AnyNullIsNull {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(Expression.class, "DateDiff", DateDiff::new);
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(DateDiff.class)
        .ternaryConfig(DateDiff::new)
        .name("date_diff");

    private final Expression unit;
    private final Expression startTimestamp;
    private final Expression endTimestamp;

    /**
     * Represents units that can be used for DATE_DIFF function and how the difference
     * between 2 dates is calculated
     */
    public enum Part implements DateTimeField {

        YEAR(ChronoUnit.YEARS::between, "years", "yyyy", "yy"),
        QUARTER(IsoFields.QUARTER_YEARS::between, "quarters", "qq", "q"),
        MONTH(ChronoUnit.MONTHS::between, "months", "mm", "m"),
        DAYOFYEAR(ChronoUnit.DAYS::between, "dy", "y"),
        DAY(ChronoUnit.DAYS::between, "days", "dd", "d"),
        WEEK(ChronoUnit.WEEKS::between, "weeks", "wk", "ww"),
        WEEKDAY(ChronoUnit.DAYS::between, "weekdays", "dw"),
        HOUR(ChronoUnit.HOURS::between, "hours", "hh"),
        MINUTE(ChronoUnit.MINUTES::between, "minutes", "mi", "n"),
        SECOND(ChronoUnit.SECONDS::between, "seconds", "ss", "s"),
        MILLISECOND(ChronoUnit.MILLIS::between, "milliseconds", "ms"),
        MICROSECOND(ChronoUnit.MICROS::between, "microseconds", "mcs"),
        NANOSECOND(ChronoUnit.NANOS::between, "nanoseconds", "ns");

        private static final Map<String, Part> NAME_TO_PART = DateTimeField.initializeResolutionMap(values());

        private final ToLongBiFunction<ZonedDateTime, ZonedDateTime> longDiffFunction;
        private final Set<String> aliases;

        Part(ToLongBiFunction<ZonedDateTime, ZonedDateTime> longDiffFunction, String... aliases) {
            this.longDiffFunction = longDiffFunction;
            this.aliases = Set.of(aliases);
        }

        public long diff(ZonedDateTime startTimestamp, ZonedDateTime endTimestamp) {
            return longDiffFunction.applyAsLong(startTimestamp, endTimestamp);
        }

        @Override
        public Iterable<String> aliases() {
            return aliases;
        }

        public static Part resolve(String dateTimeUnit) {
            Part datePartField = DateTimeField.resolveMatch(NAME_TO_PART, dateTimeUnit);
            if (datePartField == null) {
                List<String> similar = DateTimeField.findSimilar(NAME_TO_PART.keySet(), dateTimeUnit);
                String errorMessage;
                if (similar.isEmpty() == false) {
                    errorMessage = String.format(
                        Locale.ROOT,
                        "Received value [%s] is not valid date part to add; did you mean %s?",
                        dateTimeUnit,
                        similar
                    );
                } else {
                    errorMessage = String.format(
                        Locale.ROOT,
                        "A value of %s or their aliases is required; received [%s]",
                        Arrays.asList(Part.values()),
                        dateTimeUnit
                    );
                }
                throw new IllegalArgumentException(errorMessage);
            }

            return datePartField;
        }
    }

    @FunctionInfo(
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA) },
        returnType = "integer",
        signatures = { @Signature(params = { "STRING", "date|date_nanos", "date|date_nanos" }, returnType = "integer") },
        briefSummary = "Returns the difference between two timestamps in the specified unit.",
        description = """
            Subtracts the `startTimestamp` from the `endTimestamp` and returns the difference in multiples of `unit`.
            If `startTimestamp` is later than the `endTimestamp`, negative values are returned.""",
        detailedDescription = """
            **Datetime difference units**

            | unit | abbreviations |
            | --- | --- |
            | year | years, yy, yyyy |
            | quarter | quarters, qq, q |
            | month | months, mm, m |
            | dayofyear | dy, y |
            | day | days, dd, d |
            | week | weeks, wk, ww |
            | weekday | weekdays, dw |
            | hour | hours, hh |
            | minute | minutes, mi, n |
            | second | seconds, ss, s |
            | millisecond | milliseconds, ms |
            | microsecond | microseconds, mcs |
            | nanosecond | nanoseconds, ns |

            Note that while there is an overlap between the function’s supported units and
            {{esql}}’s supported time span literals, these sets are distinct and not
            interchangeable. Similarly, the supported abbreviations are conveniently shared
            with implementations of this function in other established products and not
            necessarily common with the date-time nomenclature used by {{es}}.""",
        examples = { @Example(file = "date", tag = "docsDateDiff"), @Example(description = """
            When subtracting in calendar units - like year, month a.s.o. - only the fully elapsed units are counted.
            To avoid this and obtain also remainders, simply switch to the next smaller unit and do the date math accordingly.
            """, file = "date", tag = "evalDateDiffYearForDocs") }
    )
    public DateDiff(
        Source source,
        @Param(name = "unit", type = { "keyword", "text" }, description = "Time difference unit") Expression unit,
        @Param(
            name = "startTimestamp",
            type = { "date", "date_nanos" },
            description = "A string representing a start timestamp"
        ) Expression startTimestamp,
        @Param(
            name = "endTimestamp",
            type = { "date", "date_nanos" },
            description = "A string representing an end timestamp"
        ) Expression endTimestamp,
        Configuration configuration
    ) {
        super(source, List.of(unit, startTimestamp, endTimestamp), configuration);
        this.unit = unit;
        this.startTimestamp = startTimestamp;
        this.endTimestamp = endTimestamp;
    }

    private DateDiff(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteable(Expression.class),
            ((PlanStreamInput) in).configuration()
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(unit);
        out.writeNamedWriteable(startTimestamp);
        out.writeNamedWriteable(endTimestamp);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    Expression unit() {
        return unit;
    }

    Expression startTimestamp() {
        return startTimestamp;
    }

    Expression endTimestamp() {
        return endTimestamp;
    }

    @Evaluator(extraName = "ConstantMillis", warnExceptions = { IllegalArgumentException.class, InvalidArgumentException.class })
    static int processMillis(@Fixed Part datePartFieldUnit, long startTimestamp, long endTimestamp, @Fixed ZoneId zoneId)
        throws IllegalArgumentException {
        ZonedDateTime zdtStart = ZonedDateTime.ofInstant(Instant.ofEpochMilli(startTimestamp), zoneId);
        ZonedDateTime zdtEnd = ZonedDateTime.ofInstant(Instant.ofEpochMilli(endTimestamp), zoneId);
        return safeToInt(datePartFieldUnit.diff(zdtStart, zdtEnd));
    }

    @Evaluator(extraName = "Millis", warnExceptions = { IllegalArgumentException.class, InvalidArgumentException.class })
    static int processMillis(BytesRef unit, long startTimestamp, long endTimestamp, @Fixed ZoneId zoneId) throws IllegalArgumentException {
        return processMillis(Part.resolve(unit.utf8ToString()), startTimestamp, endTimestamp, zoneId);
    }

    @Evaluator(extraName = "ConstantNanos", warnExceptions = { IllegalArgumentException.class, InvalidArgumentException.class })
    static int processNanos(@Fixed Part datePartFieldUnit, long startTimestamp, long endTimestamp, @Fixed ZoneId zoneId)
        throws IllegalArgumentException {
        ZonedDateTime zdtStart = ZonedDateTime.ofInstant(DateUtils.toInstant(startTimestamp), zoneId);
        ZonedDateTime zdtEnd = ZonedDateTime.ofInstant(DateUtils.toInstant(endTimestamp), zoneId);
        return safeToInt(datePartFieldUnit.diff(zdtStart, zdtEnd));
    }

    @Evaluator(extraName = "Nanos", warnExceptions = { IllegalArgumentException.class, InvalidArgumentException.class })
    static int processNanos(BytesRef unit, long startTimestamp, long endTimestamp, @Fixed ZoneId zoneId) throws IllegalArgumentException {
        return processNanos(Part.resolve(unit.utf8ToString()), startTimestamp, endTimestamp, zoneId);
    }

    @Evaluator(extraName = "ConstantNanosMillis", warnExceptions = { IllegalArgumentException.class, InvalidArgumentException.class })
    static int processNanosMillis(@Fixed Part datePartFieldUnit, long startTimestampNanos, long endTimestampMillis, @Fixed ZoneId zoneId)
        throws IllegalArgumentException {
        ZonedDateTime zdtStart = ZonedDateTime.ofInstant(DateUtils.toInstant(startTimestampNanos), zoneId);
        ZonedDateTime zdtEnd = ZonedDateTime.ofInstant(Instant.ofEpochMilli(endTimestampMillis), zoneId);
        return safeToInt(datePartFieldUnit.diff(zdtStart, zdtEnd));
    }

    @Evaluator(extraName = "NanosMillis", warnExceptions = { IllegalArgumentException.class, InvalidArgumentException.class })
    static int processNanosMillis(BytesRef unit, long startTimestampNanos, long endTimestampMillis, @Fixed ZoneId zoneId)
        throws IllegalArgumentException {
        return processNanosMillis(Part.resolve(unit.utf8ToString()), startTimestampNanos, endTimestampMillis, zoneId);
    }

    @Evaluator(extraName = "ConstantMillisNanos", warnExceptions = { IllegalArgumentException.class, InvalidArgumentException.class })
    static int processMillisNanos(@Fixed Part datePartFieldUnit, long startTimestampMillis, long endTimestampNanos, @Fixed ZoneId zoneId)
        throws IllegalArgumentException {
        ZonedDateTime zdtStart = ZonedDateTime.ofInstant(Instant.ofEpochMilli(startTimestampMillis), zoneId);
        ZonedDateTime zdtEnd = ZonedDateTime.ofInstant(DateUtils.toInstant(endTimestampNanos), zoneId);
        return safeToInt(datePartFieldUnit.diff(zdtStart, zdtEnd));
    }

    @Evaluator(extraName = "MillisNanos", warnExceptions = { IllegalArgumentException.class, InvalidArgumentException.class })
    static int processMillisNanos(BytesRef unit, long startTimestampMillis, long endTimestampNanos, @Fixed ZoneId zoneId)
        throws IllegalArgumentException {
        return processMillisNanos(Part.resolve(unit.utf8ToString()), startTimestampMillis, endTimestampNanos, zoneId);
    }

    @FunctionalInterface
    public interface DateDiffFactory {
        ExpressionEvaluator.Factory build(
            Source source,
            ExpressionEvaluator.Factory unitsEvaluator,
            ExpressionEvaluator.Factory startTimestampEvaluator,
            ExpressionEvaluator.Factory endTimestampEvaluator,
            ZoneId zoneId
        );
    }

    @FunctionalInterface
    public interface DateDiffConstantFactory {
        ExpressionEvaluator.Factory build(
            Source source,
            Part unitsEvaluator,
            ExpressionEvaluator.Factory startTimestampEvaluator,
            ExpressionEvaluator.Factory endTimestampEvaluator,
            ZoneId zoneId
        );
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        if (startTimestamp.dataType() == DataType.NULL || endTimestamp.dataType() == DataType.NULL) {
            // The result is null, but the optimizer does not fold every NULL-typed argument away before planning.
            return ConstantEvaluators.CONSTANT_NULL_FACTORY;
        }
        ZoneId zoneId = QuerySettings.TIME_ZONE.get(configuration().resolvedSettings());
        if (startTimestamp.dataType() == DATETIME && endTimestamp.dataType() == DATETIME) {
            return toEvaluator(toEvaluator, DateDiffConstantMillisEvaluator.Factory::new, DateDiffMillisEvaluator.Factory::new, zoneId);
        } else if (startTimestamp.dataType() == DATE_NANOS && endTimestamp.dataType() == DATE_NANOS) {
            return toEvaluator(toEvaluator, DateDiffConstantNanosEvaluator.Factory::new, DateDiffNanosEvaluator.Factory::new, zoneId);
        } else if (startTimestamp.dataType() == DATE_NANOS && endTimestamp.dataType() == DATETIME) {
            return toEvaluator(
                toEvaluator,
                DateDiffConstantNanosMillisEvaluator.Factory::new,
                DateDiffNanosMillisEvaluator.Factory::new,
                zoneId
            );
        } else if (startTimestamp.dataType() == DATETIME && endTimestamp.dataType() == DATE_NANOS) {
            return toEvaluator(
                toEvaluator,
                DateDiffConstantMillisNanosEvaluator.Factory::new,
                DateDiffMillisNanosEvaluator.Factory::new,
                zoneId
            );
        }
        throw new UnsupportedOperationException(
            "Invalid types ["
                + startTimestamp.dataType()
                + ", "
                + endTimestamp.dataType()
                + "] "
                + "If you see this error, there is a bug in DateDiff.resolveType()"
        );
    }

    private ExpressionEvaluator.Factory toEvaluator(
        ToEvaluator toEvaluator,
        DateDiffConstantFactory constantFactory,
        DateDiffFactory dateDiffFactory,
        ZoneId zoneId
    ) {
        ExpressionEvaluator.Factory startTimestampEvaluator = toEvaluator.apply(startTimestamp);
        ExpressionEvaluator.Factory endTimestampEvaluator = toEvaluator.apply(endTimestamp);

        if (unit.foldable()) {
            try {
                Part datePartField = Part.resolve(BytesRefs.toString(unit.fold(toEvaluator.foldCtx())));
                return constantFactory.build(source(), datePartField, startTimestampEvaluator, endTimestampEvaluator, zoneId);
            } catch (IllegalArgumentException e) {
                throw new InvalidArgumentException("invalid unit format for [{}]: {}", sourceText(), e.getMessage());
            }
        }
        ExpressionEvaluator.Factory unitEvaluator = toEvaluator.apply(unit);
        return dateDiffFactory.build(source(), unitEvaluator, startTimestampEvaluator, endTimestampEvaluator, zoneId);
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }

        String operationName = sourceText();
        TypeResolution resolution = isString(unit, sourceText(), FIRST).and(
            TypeResolutions.isType(startTimestamp, DataType::isDate, operationName, SECOND, "datetime or date_nanos")
        ).and(TypeResolutions.isType(endTimestamp, DataType::isDate, operationName, THIRD, "datetime or date_nanos"));

        if (resolution.unresolved()) {
            return resolution;
        }

        return TypeResolution.TYPE_RESOLVED;
    }

    @Override
    public boolean foldable() {
        return unit.foldable() && startTimestamp.foldable() && endTimestamp.foldable();
    }

    @Override
    public DataType dataType() {
        return DataType.INTEGER;
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new DateDiff(source(), newChildren.get(0), newChildren.get(1), newChildren.get(2), configuration());
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, DateDiff::new, children().get(0), children().get(1), children().get(2), configuration());
    }
}
