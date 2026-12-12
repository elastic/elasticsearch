/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser.promql;

import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.parser.ExpressionBuilder;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.parser.PromqlBaseParser.HexLiteralContext;
import org.elasticsearch.xpack.esql.parser.PromqlBaseParser.IntegerLiteralContext;
import org.elasticsearch.xpack.esql.parser.PromqlBaseParser.LabelListContext;
import org.elasticsearch.xpack.esql.parser.PromqlBaseParser.LabelListItemContext;
import org.elasticsearch.xpack.esql.parser.PromqlBaseParser.LabelNameContext;
import org.elasticsearch.xpack.esql.parser.PromqlBaseParser.StringContext;
import org.elasticsearch.xpack.esql.parser.QueryParam;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.Evaluation;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LiteralSelector;

import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Locale;

import static java.util.Collections.emptyList;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.ParamClassification.PATTERN;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.typedParsing;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.visitList;
import static org.elasticsearch.xpack.esql.parser.PromqlBaseParser.AtContext;
import static org.elasticsearch.xpack.esql.parser.PromqlBaseParser.DecimalLiteralContext;
import static org.elasticsearch.xpack.esql.parser.PromqlBaseParser.DurationContext;
import static org.elasticsearch.xpack.esql.parser.PromqlBaseParser.EvaluationContext;
import static org.elasticsearch.xpack.esql.parser.PromqlBaseParser.ExpressionContext;
import static org.elasticsearch.xpack.esql.parser.PromqlBaseParser.OffsetContext;
import static org.elasticsearch.xpack.esql.parser.PromqlBaseParser.ParenthesizedContext;
import static org.elasticsearch.xpack.esql.parser.PromqlBaseParser.TimeValueContext;
import static org.elasticsearch.xpack.esql.parser.PromqlBaseParser.ValueExpressionContext;
import static org.elasticsearch.xpack.esql.parser.promql.PromqlParserUtils.NumberBase.DECIMAL;
import static org.elasticsearch.xpack.esql.parser.promql.PromqlParserUtils.NumberBase.HEXADECIMAL;

class PromqlExpressionBuilder extends PromqlIdentifierBuilder {

    /**
     * Prometheus duration limits based on Go time.Duration (int64 nanoseconds).
     * Maximum: ~292.27 years (2^63 - 1 nanoseconds = 9,223,372,036 seconds)
     * Minimum: ~-292.27 years (-(2^63) nanoseconds = -9,223,372,037 seconds)
     */
    private static final long MAX_DURATION_SECONDS = 9223372036L;
    private static final long MIN_DURATION_SECONDS = -9223372037L;

    private final Literal start, end;
    private final QueryParams params;
    @Nullable
    private final String anyParamValue;

    /**
     * @param anyParamValue the reserved value of the enclosing ES|QL query, which a parameter can't have where PromQL reads it, or
     *                      {@code null} if none is recognized
     */
    PromqlExpressionBuilder(Literal start, Literal end, QueryParams params, @Nullable String anyParamValue, @Nullable String viewName) {
        super(viewName);
        this.start = start;
        this.end = end;
        this.params = params;
        this.anyParamValue = anyParamValue;
    }

    protected QueryParams params() {
        return params;
    }

    @Nullable
    protected String anyParamValue() {
        return anyParamValue;
    }

    protected Expression expression(ParseTree ctx) {
        return typedParsing(this, ctx, Expression.class);
    }

    protected List<Expression> expressions(List<? extends ParserRuleContext> contexts) {
        return visitList(this, contexts, Expression.class);
    }

    /**
     * Validates that a duration is within Prometheus's acceptable range (~292 years).
     * Prometheus uses Go's time.Duration internally, which is an int64 of nanoseconds.
     *
     * @param source the source location for error reporting
     * @param duration the duration to validate
     * @throws ParsingException if the duration is out of range
     */
    private static void validateDurationRange(Source source, Duration duration) {
        long seconds = duration.getSeconds();
        if (seconds > MAX_DURATION_SECONDS || seconds < MIN_DURATION_SECONDS) {
            throw new ParsingException(source, "Duration out of range");
        }
    }

    @Override
    public List<String> visitLabelList(LabelListContext ctx) {
        return ctx != null ? visitList(this, ctx.labelListItem(), String.class) : emptyList();
    }

    @Override
    public String visitLabelListItem(LabelListItemContext ctx) {
        if (ctx.groupingLabel() != null) {
            return ctx.groupingLabel().getText();
        }
        if (ctx.STRING() != null) {
            String label = string(ctx.STRING());
            if (label.isEmpty()) {
                throw new ParsingException(source(ctx), "Invalid label name for grouping [{}]", label);
            }
            return label;
        }

        TerminalNode paramNode = ctx.NAMED_OR_POSITIONAL_DOUBLE_PARAMS();
        Source paramSource = source(paramNode);
        QueryParam param = ExpressionBuilder.paramByNameOrPosition(paramNode, paramSource, params);
        if (param == null) {
            throw new ParsingException(paramSource, "Parameter [{}] value not found", paramNode.getText());
        }
        ExpressionBuilder.rejectAnyParam(params, anyParamValue, param, paramSource, paramNode.getText());
        if (param.classification() == PATTERN) {
            throw new ParsingException(
                paramSource,
                "Query parameter [{}]{}, cannot be used as an identifier",
                paramNode.getText(),
                "[" + param.name() + "] declared as a pattern"
            );
        }
        if (param.value() == null) {
            throw new ParsingException(paramSource, "Query parameter [{}] is null", paramNode.getText());
        }
        if (param.value() instanceof List<?>) {
            throw new ParsingException(paramSource, "Query parameter [{}] is a list; expected a single label name", paramNode.getText());
        }
        return String.valueOf(param.value());
    }

    @Override
    public String visitLabelName(LabelNameContext ctx) {
        if (ctx.identifier() != null) {
            return visitIdentifier(ctx.identifier());
        }
        if (ctx.STRING() != null) {
            return string(ctx.STRING());
        }
        if (ctx.INF_OR_NAN() != null) {
            return ctx.INF_OR_NAN().getText();
        }
        throw new ParsingException(source(ctx), "Expected label name, got [{}]", source(ctx).text());
    }

    @Override
    public Evaluation visitEvaluation(EvaluationContext ctx) {
        if (ctx == null) {
            return Evaluation.NONE;
        }

        Literal offset = Literal.NULL;
        Literal at = Literal.NULL;

        AtContext atCtx = ctx.at();
        if (atCtx != null) {
            Source source = source(atCtx);
            if (atCtx.AT_START() != null) {
                if (start.value() == null) {
                    throw new ParsingException(source, "@ start() can only be used if parameter [start] or [time] is provided");
                }
                at = start;
            } else if (atCtx.AT_END() != null) {
                if (end.value() == null) {
                    throw new ParsingException(source, "@ end() can only be used if parameter [end] or [time] is provided");
                }
                at = end;
            } else {
                Duration timeValue = visitTimeValue(atCtx.timeValue());
                // the value can have a floating point
                long seconds = timeValue.getSeconds();
                int nanos = timeValue.getNano();

                if (atCtx.MINUS() != null) {
                    if (seconds == Long.MIN_VALUE) {
                        throw new ParsingException(source, "Value [{}] cannot be negated due to underflow", seconds);
                    }
                    seconds = -seconds;
                    nanos = -nanos;
                }
                at = Literal.dateTime(source, Instant.ofEpochSecond(seconds, nanos));
            }
        }
        OffsetContext offsetContext = ctx.offset();
        if (offsetContext != null) {
            // an offset may be zero or negative (`offset (5s - 8)`); a range may not
            TimeValueContext timeValue = offsetContext.timeValue();
            if (timeValue == null) {
                offset = duration(offsetContext.duration().expression(), false);
            } else {
                // like Prometheus, a number of seconds truncates to the millisecond, where visitTimeValue rounds
                offset = duration(timeValue.number() != null ? timeValue.number() : timeValue, false);
            }
            // PromQL durations are unsigned magnitudes; the optional leading `-` (look ahead) is a separate token.
            // Fold the sign into a single signed duration literal, mirroring how the `@` modifier is handled above.
            if (offsetContext.MINUS() != null && offset.value() instanceof Duration d) {
                offset = Literal.timeDuration(source(offsetContext), d.negated());
            }
        }
        return new Evaluation(offset, at);
    }

    /** A range or resolution: a duration greater than zero. */
    @Override
    public Literal visitDuration(DurationContext ctx) {
        return ctx == null ? Literal.NULL : duration(ctx.expression(), true);
    }

    private Literal duration(ParserRuleContext ctx, boolean positive) {
        Object o = visit(ctx);

        // unwrap expressions to get the underlying value
        o = switch (o) {
            case LogicalPlan plan -> {
                // Scalar arithmetic has been folded and wrapped in LiteralSelector
                if (plan instanceof LiteralSelector literalSelector) {
                    yield literalSelector.literal().value();
                }
                throw new ParsingException(source(ctx), "Expected duration or numeric value, got [{}]", plan.getClass().getSimpleName());
            }
            case Literal l -> l.value();
            case Expression e -> {
                // Fallback for Expression (shouldn't happen with new logic)
                if (e.foldable()) {
                    yield e.fold(FoldContext.small());
                }
                // otherwise bail out
                throw new ParsingException(source(ctx), "Expected a duration, got [{}]", source(ctx).text());
            }
            default -> o;
        };

        Duration d = switch (o) {
            case Duration duration -> {
                // a range or resolution must be longer than zero; an offset may be zero, as in Prometheus
                if (positive && duration.isPositive() == false) {
                    throw new ParsingException(source(ctx), "Invalid time duration [{}], zero value specified", source(ctx).text());
                }
                yield duration;
            }
            // A number is a duration in seconds - a float literal, or a duration literal spelled with units, which the
            // expression grammar already reads as its number of seconds; truncated to the millisecond, like Prometheus.
            case Number num -> {
                double seconds = num.doubleValue();
                if (Double.isFinite(seconds) == false || (positive && seconds <= 0)) {
                    throw new ParsingException(source(ctx), "Duration must be positive, got [{}]s", num);
                }
                double millis = seconds * 1000.0;
                if (millis >= Long.MAX_VALUE) {
                    throw new ParsingException(source(ctx), "Duration out of range");
                }
                long wholeMillis = (long) millis;
                // Below a millisecond a range truncates to zero, which would read as no window at all; plans only keep
                // milliseconds, so it becomes the shortest range there is, with a warning.
                if (positive && wholeMillis == 0) {
                    Source source = source(ctx);
                    HeaderWarning.addWarning(
                        "Line {}:{}: duration [{}] is shorter than 1ms, using 1ms instead",
                        source.source().getLineNumber(),
                        source.source().getColumnNumber(),
                        source.text()
                    );
                    wholeMillis = 1;
                }
                Duration duration = Duration.ofMillis(wholeMillis);
                // Validate the resulting duration is within acceptable range
                validateDurationRange(source(ctx), duration);
                yield duration;
            }
            default -> throw new ParsingException(source(ctx), "Expected a duration, got [{}]", source(ctx).text());
        };
        return Literal.timeDuration(source(ctx), d);
    }

    @Override
    public Duration visitTimeValue(TimeValueContext ctx) {
        if (ctx.NAMED_OR_POSITIONAL_PARAM() != null) {
            String value = timeParameter(ctx);
            Source source = source(ctx.NAMED_OR_POSITIONAL_PARAM());
            try {
                return parseTimeValue(source, value);
            } catch (ParsingException e) {
                if (parseTemporalInstant(value) != null) {
                    throw new ParsingException(
                        source,
                        "Timestamp parameter [{}] can only be subtracted from another timestamp, as in [?_tend - ?_tstart]",
                        ctx.NAMED_OR_POSITIONAL_PARAM().getText()
                    );
                }
                throw e;
            }
        }

        if (ctx.number() != null) {
            var literal = typedParsing(this, ctx.number(), Literal.class);
            Number number = (Number) literal.value();
            if (number instanceof Double d) {
                double v = d.doubleValue();
                Source source = literal.source();
                if (Double.isFinite(v) == false) {
                    throw new ParsingException(source, "Invalid timestamp [{}]", v);
                }

                // Check if the value exceeds duration range before conversion
                if (v > MAX_DURATION_SECONDS || v < MIN_DURATION_SECONDS) {
                    throw new ParsingException(source, "Duration out of range");
                }

                // Convert to milliseconds (matching Prometheus behavior)
                double millisDouble = v * 1000.0;
                if (millisDouble >= Long.MAX_VALUE || millisDouble <= Long.MIN_VALUE) {
                    throw new ParsingException(source, "Timestamp out of bounds [{}]", v);
                }

                // Round to nearest millisecond, supporting sub-millisecond input
                long millis = Math.round(millisDouble);
                return Duration.ofMillis(millis);
            }

            // Handle integer/long values
            long longValue = number.longValue();
            if (longValue > MAX_DURATION_SECONDS || longValue < MIN_DURATION_SECONDS) {
                throw new ParsingException(literal.source(), "Duration out of range");
            }
            return Duration.ofSeconds(longValue);
        }
        return parseTimeValue(source(ctx.TIME_VALUE()), ctx.TIME_VALUE().getText());
    }

    @Override
    public Literal visitDecimalLiteral(DecimalLiteralContext ctx) {
        Source source = source(ctx);
        String text = PromqlParserUtils.stripDigitSeparators(source, ctx.getText(), DECIMAL);

        try {
            double value;
            String s = text.toLowerCase(Locale.ROOT);
            if ("inf".equals(s)) {
                value = Double.POSITIVE_INFINITY;
            } else if ("nan".equals(s)) {
                value = Double.NaN;
            } else {
                value = Double.parseDouble(text);
            }
            return Literal.fromDouble(source, value);
        } catch (NumberFormatException ne) {
            throw new ParsingException(source, "Cannot parse number [{}]", text);
        }
    }

    @Override
    public Literal visitIntegerLiteral(IntegerLiteralContext ctx) {
        Source source = source(ctx);
        String text = PromqlParserUtils.stripDigitSeparators(source, ctx.getText(), DECIMAL);

        Number value;

        try {
            value = StringUtils.parseIntegral(text);
        } catch (InvalidArgumentException siae) {
            // if it's too large, then quietly try to parse as a float instead
            try {
                // use DataTypes.DOUBLE for precise type
                return Literal.fromDouble(source, StringUtils.parseDouble(text));
            } catch (InvalidArgumentException ignored) {}

            throw new ParsingException(source, siae.getMessage());
        }

        // use type instead for precise type
        return new Literal(source, value, value instanceof Integer ? DataType.INTEGER : DataType.LONG);
    }

    @Override
    public Literal visitHexLiteral(HexLiteralContext ctx) {
        Source source = source(ctx);
        String text = PromqlParserUtils.stripDigitSeparators(source, ctx.getText(), HEXADECIMAL);

        DataType type = DataType.LONG;
        Object val;

        // remove leading 0x
        long value;
        try {
            value = Long.parseLong(text.substring(2), HEXADECIMAL.radix());
        } catch (NumberFormatException e) {
            throw new ParsingException(source, "Cannot parse hexadecimal expression [{}]", text);
        }

        // try to downsize to int
        if ((int) value == value) {
            type = DataType.INTEGER;
            val = (int) value;
        } else {
            val = value;
        }
        return new Literal(source, val, type);
    }

    @Override
    public Literal visitString(StringContext ctx) {
        Source source = source(ctx);
        return Literal.keyword(source, string(ctx.STRING()));
    }

    /**
     * Recognizes a timestamp parameter used as a subtraction operand, allowing parentheses around the parameter.
     * Other expressions return {@code null} and are parsed normally; timestamps never enter duration parsing as values.
     */
    protected Instant visitTemporalInstant(ExpressionContext ctx) {
        while (ctx instanceof ParenthesizedContext parenthesized) {
            ctx = parenthesized.expression();
        }
        if (ctx instanceof ValueExpressionContext value && value.value().constant() != null) {
            TimeValueContext timeValue = value.value().constant().timeValue();
            if (timeValue != null && timeValue.NAMED_OR_POSITIONAL_PARAM() != null) {
                return parseTemporalInstant(timeParameter(timeValue));
            }
        }
        return null;
    }

    private static Instant parseTemporalInstant(String value) {
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private String timeParameter(TimeValueContext ctx) {
        TerminalNode node = ctx.NAMED_OR_POSITIONAL_PARAM();
        Source source = source(node);
        QueryParam param = ExpressionBuilder.paramByNameOrPosition(node, source, params);
        if (param == null) {
            throw new ParsingException(source, "No value found for parameter [{}]", node.getText());
        }
        ExpressionBuilder.rejectAnyParam(params, anyParamValue, param, source, node.getText());
        if (param.type() != DataType.KEYWORD && param.type() != DataType.TEXT) {
            throw new ParsingException(
                source,
                "Expected parameter [{}] to be of type string, but found [{}]",
                node.getText(),
                param.type()
            );
        }
        return param.value().toString();
    }

    /** A duration literal such as {@code 5m}; zero is valid here, as an offset, and rejected where a range needs more. */
    private static Duration parseTimeValue(Source source, String text) {
        Duration duration = PromqlParserUtils.parseDuration(source, text);
        validateDurationRange(source, duration);
        return duration;
    }
}
