/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.promql.function;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.Version;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.HistogramFunctionCall;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlDataType;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.core.type.DataType.isDateNanos;
import static org.elasticsearch.xpack.esql.core.type.DataType.isDateTime;
import static org.elasticsearch.xpack.esql.core.type.DataType.isNull;

/**
 * Function definition record for registration and metadata.
 */
public final class PromqlFunctionDefinition {

    private final String name;
    private final FunctionType functionType;
    private final PromqlFunctionArity arity;
    private final boolean variadic;
    private final FunctionBuilder esqlBuilder;
    private final String description;
    private final String extendedDescription;
    private final List<PromqlParamInfo> params;
    private final List<String> examples;
    private final CounterSupport counterSupport;
    private final TransportVersion counterSupportSince;
    private final ClassicHistogramHandler classicHistogramHandler;
    private final String stdDivergence;
    private final List<StackAvailability> stack;

    @FunctionalInterface
    public interface FunctionBuilder {
        Expression build(Source source, Expression target, PromqlFunctionRegistry.PromqlContext ctx, List<Expression> extraParams);
    }

    /**
     * Builds the specialized logical plan node used to evaluate classic histogram.
     */
    @FunctionalInterface
    public interface ClassicHistogramHandler {
        HistogramFunctionCall build(Source source, LogicalPlan child, PromqlFunctionDefinition definition, List<Expression> extraParams);
    }

    /**
     * Constructor reference for a unary function whose non-finite behavior is selectable, i.e. a constructor of the
     * form {@code (source, field, allowNonFinite)}. Used by {@link Builder#unaryNonFiniteValueTransformation} to build
     * the PromQL variant of math functions that must follow IEEE-754 semantics.
     */
    @FunctionalInterface
    public interface NonFiniteUnaryBuilder {
        Expression build(Source source, Expression field, boolean allowNonFinite);
    }

    /**
     * Describes whether a PromQL function supports counter metric types.
     * <p>
     * This is an ES|QL implementation detail — in real PromQL, all functions work with any numeric type.
     * ES|QL distinguishes counter types from plain numerics internally, and some ESQL functions only
     * accept one or the other.
     */
    public enum CounterSupport {
        /** Only accepts counter types (e.g., rate, increase, irate). */
        REQUIRED,
        /** Accepts both counter and non-counter types. */
        SUPPORTED,
        /** Only accepts non-counter numeric types. */
        UNSUPPORTED
    }

    /**
     * Builds an ES|QL expression for a PromQL date/time extraction function (e.g. year, month, day_of_month).
     */
    @FunctionalInterface
    public interface DateTimeFunctionBuilder {
        Expression build(Source source, Expression date, Configuration configuration);
    }

    @FunctionalInterface
    public interface PromqlBinaryOptionalValueTransformation {
        Expression build(Source source, Expression value, Expression toNearest, Configuration configuration);
    }

    public record PromqlParamInfo(String name, PromqlDataType type, String description, boolean optional, boolean child) {
        public static PromqlParamInfo child(String name, PromqlDataType type, String description) {
            return new PromqlParamInfo(name, type, description, false, true);
        }

        public static PromqlParamInfo of(String name, PromqlDataType type, String description) {
            return new PromqlParamInfo(name, type, description, false, false);
        }

        public static PromqlParamInfo optional(String name, PromqlDataType type, String description) {
            return new PromqlParamInfo(name, type, description, true, false);
        }

        /**
         * Creates a parameter that is both optional and acts as the primary child expression for the function.
         */
        public static PromqlParamInfo optionalChild(String name, PromqlDataType type, String description) {
            return new PromqlParamInfo(name, type, description, true, true);
        }
    }

    /**
     * Represents the parameter count constraints for a PromQL function.
     */
    public record PromqlFunctionArity(int min, int max) {

        // Common arity patterns as constants
        public static final PromqlFunctionDefinition.PromqlFunctionArity NONE = new PromqlFunctionDefinition.PromqlFunctionArity(0, 0);
        public static final PromqlFunctionDefinition.PromqlFunctionArity ONE = new PromqlFunctionDefinition.PromqlFunctionArity(1, 1);
        public static final PromqlFunctionDefinition.PromqlFunctionArity TWO = new PromqlFunctionDefinition.PromqlFunctionArity(2, 2);

        public PromqlFunctionArity {
            if (min < 0) {
                throw new IllegalArgumentException("min must be non-negative");
            }
            if (max < min) {
                throw new IllegalArgumentException("max must be >= min");
            }
        }

        private static PromqlFunctionDefinition.PromqlFunctionArity fixed(int count) {
            return switch (count) {
                case 0 -> NONE;
                case 1 -> ONE;
                case 2 -> TWO;
                default -> new PromqlFunctionDefinition.PromqlFunctionArity(count, count);
            };
        }

        private static PromqlFunctionDefinition.PromqlFunctionArity range(int min, int max) {
            return min == max ? fixed(min) : new PromqlFunctionDefinition.PromqlFunctionArity(min, max);
        }

        private static PromqlFunctionDefinition.PromqlFunctionArity optional(int max) {
            return new PromqlFunctionDefinition.PromqlFunctionArity(0, max);
        }
    }

    private PromqlFunctionDefinition(
        String name,
        FunctionType functionType,
        PromqlFunctionArity arity,
        boolean variadic,
        FunctionBuilder esqlBuilder,
        String description,
        String extendedDescription,
        List<PromqlParamInfo> params,
        List<String> examples,
        CounterSupport counterSupport,
        TransportVersion counterSupportSince,
        ClassicHistogramHandler classicHistogramHandler,
        String stdDivergence,
        List<StackAvailability> stack
    ) {
        Objects.requireNonNull(name, "name cannot be null");
        Objects.requireNonNull(functionType, "functionType cannot be null");
        Objects.requireNonNull(arity, "arity cannot be null");
        Objects.requireNonNull(esqlBuilder, "esqlBuilder cannot be null");
        Objects.requireNonNull(description, "description cannot be null");
        Objects.requireNonNull(params, "params cannot be null");
        Objects.requireNonNull(examples, "examples cannot be null");
        Objects.requireNonNull(counterSupport, "counterSupport cannot be null");
        if (classicHistogramHandler != null && functionType != FunctionType.HISTOGRAM) {
            throw new IllegalArgumentException("classicHistogramHandler may only be set for histogram functions");
        }
        // A variadic function repeats its trailing parameter, so its declared parameter list cannot enumerate the (unbounded)
        // maximum argument count; the fixed-arity equality only applies to non-variadic functions.
        if (variadic == false && arity.max() != params.size()) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.ROOT,
                    "Arity max %d does not match number of parameters %d for function %s",
                    arity.max(),
                    params.size(),
                    name
                )
            );
        }
        if (params.isEmpty() == false && params.stream().filter(PromqlParamInfo::child).count() != 1) {
            throw new IllegalArgumentException("If a function takes parameters, there must be exactly one child parameter");
        }
        this.name = name;
        this.functionType = functionType;
        this.arity = arity;
        this.variadic = variadic;
        this.esqlBuilder = esqlBuilder;
        this.description = description;
        // Optional: extra description paragraph rendered only on the function's own page, not in the brief overview.
        this.extendedDescription = extendedDescription;
        this.params = params;
        this.examples = examples;
        this.counterSupport = counterSupport;
        this.counterSupportSince = counterSupportSince;
        this.classicHistogramHandler = classicHistogramHandler;
        // Optional: only set for functions that reject some uses Prometheus accepts, or whose results differ from it.
        this.stdDivergence = stdDivergence;
        // Stack availability rendered into the docs applies_to badge. Empty until declared; the docs generator rejects
        // any registered function that leaves this unset.
        this.stack = stack;
    }

    public String name() {
        return name;
    }

    public FunctionType functionType() {
        return functionType;
    }

    public PromqlFunctionArity arity() {
        return arity;
    }

    /**
     * Whether the function repeats its trailing parameter an unbounded number of times (for example {@code label_join}'s
     * source labels). A variadic function's declared {@link #params()} list carries a single representative entry for the
     * repeating parameter rather than one entry per argument, so callers must not assume {@code params().size()} equals the
     * actual argument count.
     */
    public boolean variadic() {
        return variadic;
    }

    public FunctionBuilder esqlBuilder() {
        return esqlBuilder;
    }

    public String description() {
        return description;
    }

    /**
     * Additional description detail rendered only on the function's own reference page (after the brief summary), not
     * in the per-category functions overview. Used to keep the overview summaries short while documenting fuller
     * behavior on the dedicated page. {@code null} when the function has no extra detail.
     */
    public String extendedDescription() {
        return extendedDescription;
    }

    public List<PromqlParamInfo> params() {
        return params;
    }

    public List<String> examples() {
        return examples;
    }

    public CounterSupport counterSupport() {
        return counterSupport;
    }

    /**
     * Whether the function takes a counter as is in a query whose oldest node is on {@code minimumVersion}.
     */
    public boolean takesCounter(TransportVersion minimumVersion) {
        return counterSupport != CounterSupport.UNSUPPORTED
            && (counterSupportSince == null || minimumVersion.supports(counterSupportSince));
    }

    /**
     * Returns the specialized classic histogram handler, or {@code null} when this histogram function only supports the
     * regular native-histogram translation path.
     */
    public ClassicHistogramHandler classicHistogramHandler() {
        if (functionType != FunctionType.HISTOGRAM) {
            throw new IllegalStateException("classicHistogramHandler may only be called for histogram functions");
        }
        return classicHistogramHandler;
    }

    /**
     * The "Differences from Prometheus" note rendered in the generated function docs: the uses of this function that
     * Prometheus accepts and Elasticsearch rejects, and the uses that return a different result. {@code null} when the
     * function matches the Prometheus reference behavior.
     */
    public String stdDivergence() {
        return stdDivergence;
    }

    /**
     * The {@code stack} availability entries rendered into this function's docs {@code applies_to} badge (for example
     * {@code preview 9.4, ga 9.5}). Empty when the function has not declared its availability, which the docs generator
     * treats as an error so every registered function must declare one.
     */
    public List<StackAvailability> stack() {
        return stack;
    }

    @Override
    public String toString() {
        return name;
    }

    public static final PromqlParamInfo RANGE_VECTOR = PromqlParamInfo.child("v", PromqlDataType.RANGE_VECTOR, "Range vector input.");
    public static final PromqlParamInfo INSTANT_VECTOR = PromqlParamInfo.child("v", PromqlDataType.INSTANT_VECTOR, "Instant vector input.");
    public static final PromqlParamInfo INSTANT_VECTOR_OPTIONAL = PromqlParamInfo.optionalChild(
        "v",
        PromqlDataType.INSTANT_VECTOR,
        "Optional instant vector input. If omitted, evaluation timestamp is used."
    );
    public static final PromqlParamInfo SCALAR = PromqlParamInfo.child("s", PromqlDataType.SCALAR, "Scalar value.");
    public static final PromqlParamInfo QUANTILE = PromqlParamInfo.of("φ", PromqlDataType.SCALAR, "Quantile value (0 ≤ φ ≤ 1).");
    public static final PromqlParamInfo K = PromqlParamInfo.of("k", PromqlDataType.SCALAR, "Number of series to keep.");
    public static final PromqlParamInfo RATIO = PromqlParamInfo.of(
        "r",
        PromqlDataType.SCALAR,
        "Ratio of series to keep (-1 ≤ r ≤ 1); the absolute value selects the share, " + "a negative r inverts the selection."
    );
    public static final PromqlParamInfo TO_NEAREST = PromqlParamInfo.optional(
        "to_nearest",
        PromqlDataType.SCALAR,
        "Round to nearest multiple of this value."
    );
    public static final PromqlParamInfo MIN_SCALAR = PromqlParamInfo.of("min", PromqlDataType.SCALAR, "Minimum value.");
    public static final PromqlParamInfo MAX_SCALAR = PromqlParamInfo.of("max", PromqlDataType.SCALAR, "Maximum value.");
    public static final PromqlParamInfo LOWER_SCALAR = PromqlParamInfo.of("lower", PromqlDataType.SCALAR, "Lower bound of the range.");
    public static final PromqlParamInfo UPPER_SCALAR = PromqlParamInfo.of("upper", PromqlDataType.SCALAR, "Upper bound of the range.");

    /**
     * Shared extended-description fragment for the counter rate family ({@code rate}, {@code irate}, {@code increase}),
     * set as each function's {@link Builder#extendedDescription} so it appears only on the dedicated function page, not
     * in the brief functions overview. Documents Elasticsearch behavior that is consistent with Prometheus.
     */
    public static final String COUNTER_RATE_BEHAVIOR =
        "Requires a counter input; non-counter inputs are automatically coerced with `to_counter`. The metric's "
            + "configured temporality (cumulative or delta) is honored. The result is always a `double`.";

    /**
     * Difference note for {@code rate} and {@code increase}: unlike Prometheus, which extrapolates within each
     * (overlapping) range window, Elasticsearch evaluates these over fixed time buckets and interpolates the counter
     * value at interior bucket boundaries from the adjacent buckets' samples. See
     * {@code RateDoubleGroupingAggregatorFunction}.
     */
    public static final String RATE_INCREASE_NOTE =
        "{{es}} computes the value over fixed time buckets and, at bucket boundaries, interpolates the counter value "
            + "from the adjacent buckets' samples, falling back to {{prom}}-style extrapolation wherever an adjacent "
            + "bucket has no samples (the series edges and any gaps). {{prom}} instead extrapolates within each range "
            + "window, so results can differ slightly.";
    /**
     * Shared extended-description fragment for the gauge family ({@code delta}, {@code idelta}, {@code deriv}), set as
     * each function's {@link Builder#extendedDescription} so it appears only on the dedicated function page, not in the
     * brief functions overview. Documents the transparent {@code to_gauge} coercion, which matches Prometheus semantics
     * and so is not a "Differences from Prometheus" note. (Native histogram support is covered by the page-level
     * limitations note rather than repeated here.)
     */
    public static final String GAUGE_FAMILY_BEHAVIOR =
        "Operates on gauges: counter inputs are automatically and transparently converted to a gauge with `to_gauge`. "
            + "The result is always a `double`.";
    public static final String FIRST_LAST_NOTE =
        "Accepts additional {{es}} field types (for example `keyword`, `ip`, and `date`) and returns counter inputs "
            + "unchanged rather than rejecting or converting them.";
    /**
     * Shared "Differences from Prometheus" fragment for the histogram functions that estimate from buckets
     * ({@code histogram_quantile}, {@code histogram_fraction}).
     */
    public static final String HISTOGRAM_OVER_SELECTION_NOT_SUPPORTED_YET =
        "{applies_to}`serverless: ga` {applies_to}`stack: ga 9.6+` An argument computed by `topk`, `bottomk`, `limitk`, "
            + "`limit_ratio`, or `without(...)`, such as `histogram_quantile(0.9, topk(5, a))`, isn't supported yet. Aggregate with "
            + "`by(...)` first, such as `histogram_quantile(0.9, topk(5, sum by (job, le) (a)))`.";
    /**
     * Shared "Differences from Prometheus" note for the native-histogram component functions ({@code histogram_count},
     * {@code histogram_sum}, {@code histogram_avg}).
     */
    public static final String NATIVE_HISTOGRAM_ONLY_NOTE =
        "Accepts only native histograms. Classic histogram buckets, such as `rate(x_bucket[5m])`, return an error, where "
            + "{{prom}} returns no results.";
    public static final String COUNT_NOTE = "Returns a `long` integer count rather than a floating-point value.";
    /**
     * Shared "Differences from Prometheus" note for the quantiles computed by {@code Percentile}. Its default HYBRID
     * digest keeps every value, and returns the same linear interpolation as Prometheus, until it holds 20 times the
     * compression ({@code QuantileStates.DEFAULT_COMPRESSION}, 1000) values. It then switches to a t-digest. Update the
     * threshold here when either of them changes.
     */
    public static final String QUANTILE_APPROXIMATION_NOTE =
        "With 20,000 or more values, results are approximate, using a t-digest, and can differ slightly from {{prom}}. "
            + "With fewer values, results are exact, with the same linear interpolation as {{prom}}.";
    /**
     * Extends {@link #QUANTILE_APPROXIMATION_NOTE} for the quantiles that rank non-finite samples rather than
     * discarding them. Only accurate for a quantile backed by the non-finite-preserving aggregator.
     */
    public static final String QUANTILE_NOTE = QUANTILE_APPROXIMATION_NOTE
        + " Non-finite values are ranked as `NaN` < `-Inf` < finite < `+Inf`, the same order {{prom}} sorts by. A "
        + "rank landing exactly on a sample returns that sample, whereas {{prom}} still averages in the neighbouring "
        + "sample weighted by zero, so it returns `NaN` wherever that neighbour is an infinity.";

    /**
     * Stack (versioned Elasticsearch) releases that PromQL function documentation can reference. Kept as a small closed
     * set so individual function definitions cannot introduce free-text version strings; add a constant here when a new
     * release starts shipping PromQL functions. The rendered label is derived from {@link Version} so it cannot drift.
     */
    public enum PromqlDocsVersion {
        V_9_4(Version.V_9_4_0),
        V_9_5(Version.V_9_5_0),
        V_9_6(Version.V_9_6_0),
        V_9_7(Version.V_9_7_0);

        private final Version version;

        PromqlDocsVersion(Version version) {
            this.version = version;
        }

        /** Major.minor label used inside an {@code applies_to} badge, for example {@code "9.4"}. */
        String docsLabel() {
            return version.major + "." + version.minor;
        }
    }

    /**
     * A single {@code stack} availability entry for a function's docs badge: a lifecycle state and the release it
     * applies from, for example {@code preview 9.4} or {@code ga 9.5}.
     */
    public record StackAvailability(FunctionAppliesToLifecycle lifecycle, PromqlDocsVersion since) {
        /**
         * Renders this entry as it appears inside a {@code stack:} badge, for example {@code "preview 9.4"}.
         * */
        String appliesTo() {
            return lifecycle.name().toLowerCase(Locale.ROOT) + " " + since.docsLabel();
        }
    }

    /**
     * Convenience factory for a {@code preview} stack availability entry.
     */
    public static StackAvailability preview(PromqlDocsVersion version) {
        return new StackAvailability(FunctionAppliesToLifecycle.PREVIEW, version);
    }

    /**
     * Convenience factory for a {@code ga} stack availability entry.
     */
    public static StackAvailability ga(PromqlDocsVersion version) {
        return new StackAvailability(FunctionAppliesToLifecycle.GA, version);
    }

    /**
     * Stack availability for PromQL functions that shipped as a preview in 9.4 and became generally available in 9.5.
     */
    public static final List<StackAvailability> STACK_PREVIEW_9_4_GA_9_5 = List.of(
        preview(PromqlDocsVersion.V_9_4),
        ga(PromqlDocsVersion.V_9_5)
    );

    /**
     * Stack availability for PromQL functions first implemented (and generally available) in 9.5.
     */
    public static final List<StackAvailability> STACK_GA_9_5 = List.of(ga(PromqlDocsVersion.V_9_5));

    /**
     * Stack availability for PromQL functions that ship as generally available in 9.6.
     */
    public static final List<StackAvailability> STACK_GA_9_6 = List.of(ga(PromqlDocsVersion.V_9_6));

    /**
     * Stack availability for PromQL functions that ship as a preview in 9.7.
     */
    public static final List<StackAvailability> STACK_PREVIEW_9_7 = List.of(preview(PromqlDocsVersion.V_9_7));

    /**
     * Stack availability for PromQL functions that ship as generally available in 9.7.
     */
    public static final List<StackAvailability> STACK_GA_9_7 = List.of(ga(PromqlDocsVersion.V_9_7));

    /**
     * Scales a PromQL quantile φ (in the range [0, 1]) to the percentile value (in the range [0, 100]) expected by
     * the ES|QL {@code PERCENTILE} aggregation that PromQL {@code quantile} and {@code quantile_over_time} translate
     * into. Without this scaling, e.g. {@code quantile(1.0, x)} would collapse to the 0.01th percentile (≈ the
     * minimum) instead of returning the maximum.
     */
    public static Expression quantileToPercentile(Source source, Expression phi) {
        return new Mul(source, phi, Literal.fromDouble(source, 100.0));
    }

    /**
     * Create a builder for a {@link PromqlFunctionDefinition}.
     */
    public static Builder def() {
        return new Builder();
    }

    /**
     * A builder for {@link PromqlFunctionDefinition}s. Get one from {@link #def}.
     */
    public static class Builder {
        private final List<String> examples = new ArrayList<>();
        private FunctionType functionType;
        private PromqlFunctionArity arity;
        private boolean variadic;
        private FunctionBuilder builder;
        private String description;
        private String extendedDescription;
        private List<PromqlParamInfo> params;
        private CounterSupport counterSupport = CounterSupport.UNSUPPORTED;
        private TransportVersion counterSupportSince;
        private ClassicHistogramHandler classicHistogramHandler;
        private String stdDivergence;
        private List<StackAvailability> stack = List.of();

        public PromqlFunctionDefinition.Builder counterSupport(CounterSupport counterSupport) {
            this.counterSupport = counterSupport;
            return this;
        }

        /**
         * {@link CounterSupport#SUPPORTED} for a function that nodes before {@code version} only run over a gauge: it takes a
         * counter as is once every node of the query is on {@code version}.
         */
        public PromqlFunctionDefinition.Builder counterSupportedSince(TransportVersion version) {
            this.counterSupportSince = version;
            return counterSupport(CounterSupport.SUPPORTED);
        }

        public PromqlFunctionDefinition.Builder description(String description) {
            this.description = description;
            return this;
        }

        /**
         * Adds a description paragraph rendered only on the function's own reference page, after the brief summary. Use
         * this for behavior detail that should not bloat the short summaries shown in the functions overview. Omit for
         * functions whose full description fits in {@link #description}.
         */
        public PromqlFunctionDefinition.Builder extendedDescription(String extendedDescription) {
            this.extendedDescription = extendedDescription;
            return this;
        }

        /**
         * Documents how this function's Elasticsearch behavior diverges from the Prometheus reference: the uses it
         * rejects, and the uses that return a different result. Rendered as a "Differences from Prometheus" section in
         * the generated docs. Omit for functions that match Prometheus.
         */
        public PromqlFunctionDefinition.Builder stdDivergence(String stdDivergence) {
            this.stdDivergence = stdDivergence;
            return this;
        }

        /**
         * Declares the {@code stack} availability rendered into the function's docs {@code applies_to} badge. Use the
         * {@link PromqlFunctionDefinition#STACK_PREVIEW_9_4_GA_9_5} / {@link PromqlFunctionDefinition#STACK_GA_9_5}
         * presets for the common cases. Serverless availability is not declared separately. A list that includes
         * {@code ga} leaves serverless to the docs page frontmatter. A preview-only list is also preview on serverless,
         * and the generated badge says so.
         */
        public PromqlFunctionDefinition.Builder stack(List<StackAvailability> stack) {
            this.stack = stack;
            return this;
        }

        public PromqlFunctionDefinition.Builder example(String example) {
            this.examples.add(example);
            return this;
        }

        public PromqlFunctionDefinition.Builder unaryValueTransformation(BiFunction<Source, Expression, ? extends Expression> ctorRef) {
            this.functionType = FunctionType.VALUE_TRANSFORMATION;
            this.arity = PromqlFunctionArity.ONE;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.apply(source, target);
            this.params = List.of(INSTANT_VECTOR);
            return this;
        }

        /**
         * Registers a unary math function whose PromQL variant must preserve non-finite results ({@code NaN}/{@code ±Inf})
         * rather than reject them to {@code null}. The input is coerced to {@code double} so the function evaluates with
         * IEEE-754 semantics regardless of the metric's stored type (e.g. {@code sqrt(-x)} yields {@code NaN} even for a
         * {@code long}/{@code integer} metric), and the function is constructed with its non-finite-preserving flag set.
         */
        public PromqlFunctionDefinition.Builder unaryNonFiniteValueTransformation(NonFiniteUnaryBuilder ctorRef) {
            return unaryValueTransformation((source, field) -> ctorRef.build(source, new ToDouble(source, field), true));
        }

        public PromqlFunctionDefinition.Builder binaryValueTransformation(
            PromqlParamInfo p,
            FunctionDefinition.BinaryBuilder<? extends Expression> ctorRef
        ) {
            this.functionType = FunctionType.VALUE_TRANSFORMATION;
            this.arity = PromqlFunctionArity.TWO;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.build(source, target, extraParams.getFirst());
            this.params = List.of(INSTANT_VECTOR, p);
            return this;
        }

        public PromqlFunctionDefinition.Builder binaryOptionalValueTransformation(
            PromqlParamInfo p,
            PromqlBinaryOptionalValueTransformation ctorRef
        ) {
            this.functionType = FunctionType.VALUE_TRANSFORMATION;
            this.arity = PromqlFunctionArity.range(1, 2);
            this.builder = (source, target, ctx, extraParams) -> ctorRef.build(
                source,
                target,
                extraParams.isEmpty() ? null : extraParams.getFirst(),
                ctx.configuration()
            );
            this.params = List.of(INSTANT_VECTOR, p);
            return this;
        }

        public PromqlFunctionDefinition.Builder ternaryValueTransformation(
            PromqlParamInfo p1,
            PromqlParamInfo p2,
            FunctionDefinition.TernaryBuilder<? extends Expression> ctorRef
        ) {
            this.functionType = FunctionType.VALUE_TRANSFORMATION;
            this.arity = PromqlFunctionArity.fixed(3);
            this.builder = (source, target, ctx, extraParams) -> ctorRef.build(source, target, extraParams.getFirst(), extraParams.get(1));
            this.params = List.of(INSTANT_VECTOR, p1, p2);
            return this;
        }

        public PromqlFunctionDefinition.Builder withinSeries(FunctionDefinition.TernaryBuilder<? extends Expression> ctorRef) {
            this.functionType = FunctionType.WITHIN_SERIES_AGGREGATION;
            this.arity = PromqlFunctionArity.ONE;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.build(source, target, ctx.window(), ctx.timestamp());
            this.params = List.of(RANGE_VECTOR);
            return this;
        }

        public PromqlFunctionDefinition.Builder withinSeries(
            PromqlParamInfo paramInfo,
            FunctionDefinition.QuaternaryBuilder<? extends Expression> ctorRef
        ) {
            this.functionType = FunctionType.WITHIN_SERIES_AGGREGATION;
            this.arity = PromqlFunctionArity.TWO;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.build(
                source,
                target,
                extraParams.getFirst(),
                ctx.window(),
                ctx.timestamp()
            );
            this.params = List.of(paramInfo, RANGE_VECTOR);
            return this;
        }

        /** Defines a range-vector function whose scalar parameter follows the range vector. */
        public PromqlFunctionDefinition.Builder withinSeriesRangeFirst(PromqlParamInfo parameter, FunctionBuilder builder) {
            this.functionType = FunctionType.WITHIN_SERIES_AGGREGATION;
            this.arity = PromqlFunctionArity.TWO;
            this.params = List.of(RANGE_VECTOR, parameter);
            this.builder = builder;
            return this;
        }

        public PromqlFunctionDefinition.Builder withinSeriesOverTime(FunctionDefinition.TernaryBuilder<? extends Expression> ctorRef) {
            this.functionType = FunctionType.WITHIN_SERIES_AGGREGATION;
            this.arity = PromqlFunctionArity.ONE;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.build(source, target, Literal.TRUE, ctx.window());
            this.params = List.of(RANGE_VECTOR);
            return this;
        }

        public PromqlFunctionDefinition.Builder withinSeriesOverTimeBinary(
            PromqlParamInfo paramInfo,
            FunctionDefinition.QuaternaryBuilder<? extends Expression> ctorRef
        ) {
            this.functionType = FunctionType.WITHIN_SERIES_AGGREGATION;
            this.arity = PromqlFunctionArity.TWO;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.build(
                source,
                target,
                Literal.TRUE,
                ctx.window(),
                extraParams.getFirst()
            );
            this.params = List.of(paramInfo, RANGE_VECTOR);
            return this;
        }

        public PromqlFunctionDefinition.Builder acrossSeries(BiFunction<Source, Expression, ? extends Expression> ctorRef) {
            this.functionType = FunctionType.ACROSS_SERIES_AGGREGATION;
            this.arity = PromqlFunctionArity.ONE;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.apply(source, target);
            this.params = List.of(INSTANT_VECTOR);
            return this;
        }

        public PromqlFunctionDefinition.Builder acrossSeriesBinary(
            PromqlParamInfo paramInfo,
            FunctionDefinition.QuaternaryBuilder<? extends Expression> ctorRef
        ) {
            this.functionType = FunctionType.ACROSS_SERIES_AGGREGATION;
            this.arity = PromqlFunctionArity.TWO;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.build(
                source,
                target,
                Literal.TRUE,
                ctx.window(),
                extraParams.getFirst()
            );
            this.params = List.of(paramInfo, INSTANT_VECTOR);
            return this;
        }

        public PromqlFunctionDefinition.Builder acrossSeriesBinaryReduceSortDesc(PromqlParamInfo paramInfo) {
            return acrossSeriesBinaryReduceSort(paramInfo, Order.OrderDirection.DESC);
        }

        public PromqlFunctionDefinition.Builder acrossSeriesBinaryReduceSortAsc(PromqlParamInfo paramInfo) {
            return acrossSeriesBinaryReduceSort(paramInfo, Order.OrderDirection.ASC);
        }

        private PromqlFunctionDefinition.Builder acrossSeriesBinaryReduceSort(
            PromqlParamInfo paramInfo,
            Order.OrderDirection orderDirection
        ) {
            this.functionType = FunctionType.ACROSS_SERIES_REDUCTION;
            this.arity = PromqlFunctionArity.TWO;
            this.builder = (source, target, ctx, extraParams) -> new Order(source, target, orderDirection, Order.NullsPosition.LAST);
            this.params = List.of(paramInfo, INSTANT_VECTOR);
            return this;
        }

        /**
         * Across-series reduction that keeps {@code k} arbitrary elements with no value-based ranking.
         * The {@link FunctionBuilder} returns {@code null} to signal "no sort order" to the translator,
         * which emits a {@link org.elasticsearch.xpack.esql.plan.logical.TopNBy} with an empty order list.
         */
        public PromqlFunctionDefinition.Builder acrossSeriesBinaryReduceUnordered(PromqlParamInfo paramInfo) {
            this.functionType = FunctionType.ACROSS_SERIES_REDUCTION;
            this.arity = PromqlFunctionArity.TWO;
            this.builder = (source, target, ctx, extraParams) -> null;
            this.params = List.of(paramInfo, INSTANT_VECTOR);
            return this;
        }

        /**
         * Across-series reduction that retains an approximate ratio of elements via hash sampling.
         * Like the metadata-manipulation functions this is not lowered through the generic {@link FunctionBuilder}:
         * the translator emits a {@link org.elasticsearch.xpack.esql.plan.logical.Filter} over the internal
         * {@link org.elasticsearch.xpack.esql.expression.promql.function.HashOffset} sampling offset directly
         * (see {@code TranslatePromqlToEsqlPlan}), since it needs the collapsed child plan and its grouping
         * columns, which the {@link PromqlFunctionRegistry.PromqlContext} does not carry.
         */
        public PromqlFunctionDefinition.Builder acrossSeriesBinaryRatioReduce(PromqlParamInfo ratioParam) {
            this.functionType = FunctionType.ACROSS_SERIES_REDUCTION;
            this.arity = PromqlFunctionArity.TWO;
            this.builder = (source, target, ctx, extraParams) -> {
                throw new UnsupportedOperationException("limit_ratio is translated directly, not built via the generic function builder");
            };
            this.params = List.of(ratioParam, INSTANT_VECTOR);
            return this;
        }

        public PromqlFunctionDefinition.Builder histogramUnary(BiFunction<Source, Expression, ? extends Expression> ctorRef) {
            this.functionType = FunctionType.HISTOGRAM;
            this.arity = PromqlFunctionArity.ONE;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.apply(source, target);
            this.params = List.of(INSTANT_VECTOR);
            return this;
        }

        public PromqlFunctionDefinition.Builder histogramBinary(PromqlParamInfo paramInfo, FunctionBuilder builder) {
            this.functionType = FunctionType.HISTOGRAM;
            this.arity = PromqlFunctionArity.TWO;
            this.builder = builder;
            this.params = List.of(paramInfo, INSTANT_VECTOR);
            return this;
        }

        public PromqlFunctionDefinition.Builder histogramTernary(PromqlParamInfo p1, PromqlParamInfo p2, FunctionBuilder builder) {
            this.functionType = FunctionType.HISTOGRAM;
            this.arity = PromqlFunctionArity.fixed(3);
            this.builder = builder;
            this.params = List.of(p1, p2, INSTANT_VECTOR);
            return this;
        }

        /**
         * Configures the specialized logical plan node used for classic histograms.
         */
        public PromqlFunctionDefinition.Builder classicHistogramHandler(ClassicHistogramHandler classicHistogramHandler) {
            if (functionType != FunctionType.HISTOGRAM) {
                throw new IllegalStateException("classicHistogramHandler may only be configured for histogram functions");
            }
            this.classicHistogramHandler = Objects.requireNonNull(classicHistogramHandler);
            return this;
        }

        public PromqlFunctionDefinition.Builder scalar(Function<Source, ? extends Expression> ctorRef) {
            this.functionType = FunctionType.SCALAR;
            this.arity = PromqlFunctionArity.NONE;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.apply(source);
            this.params = List.of();
            return this;
        }

        public PromqlFunctionDefinition.Builder scalarWithStep(BiFunction<Source, Expression, ? extends Expression> ctorRef) {
            this.functionType = FunctionType.SCALAR;
            this.arity = PromqlFunctionArity.NONE;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.apply(source, ctx.step());
            this.params = List.of();
            return this;
        }

        /**
         * Builds a required-argument time-extraction function over an instant vector (e.g. {@code timestamp(v)}).
         */
        public PromqlFunctionDefinition.Builder unaryTimeExtraction(FunctionBuilder functionBuilder) {
            this.functionType = FunctionType.TIME_EXTRACTION;
            this.arity = PromqlFunctionArity.ONE;
            this.builder = functionBuilder;
            this.params = List.of(INSTANT_VECTOR);
            return this;
        }

        /**
         * Builds a date/time extraction function that accepts an optional instant vector argument.
         * When no argument is provided, the evaluation step timestamp (or fallback timestamp) is used.
         * When the argument is a numeric value (seconds since epoch), it is converted to a datetime first.
         */
        public PromqlFunctionDefinition.Builder dateTime(DateTimeFunctionBuilder ctorRef) {
            this.functionType = FunctionType.TIME_EXTRACTION;
            this.arity = PromqlFunctionArity.optional(1);
            this.builder = (source, target, ctx, extraParams) -> {
                var step = ctx.step();
                var defaultTimestamp = (step == null || isNull(step.dataType())) ? ctx.timestamp() : step;
                var date = target == null ? defaultTimestamp : target;

                if (isDateTime(date.dataType()) || isDateNanos(date.dataType())) {
                    return ctorRef.build(source, date, ctx.configuration());
                } else {
                    return ctorRef.build(
                        source,
                        new ToDatetime(
                            source,
                            new Mul(source, new ToDouble(source, date), Literal.fromDouble(source, 1000.0)),
                            ctx.configuration().withSetting(QuerySettings.TIME_ZONE, ZoneOffset.UTC)
                        ),
                        ctx.configuration()
                    );
                }
            };
            this.params = List.of(INSTANT_VECTOR_OPTIONAL);
            return this;
        }

        /**
         * Builds a function that converts a scalar into a vector. There should only ever
         * be one of these functions. It's built in {@link PromqlBuiltinFunctionDefinitions}.
         * So this is package private.
         */
        PromqlFunctionDefinition.Builder vectorConversion() {
            this.functionType = FunctionType.VECTOR_CONVERSION;
            this.arity = PromqlFunctionArity.ONE;
            this.builder = (source, target, ctx, extraParams) -> target;
            this.params = List.of(SCALAR);
            return this;
        }

        public PromqlFunctionDefinition.Builder scalarConversion(BiFunction<Source, Expression, ? extends Expression> ctorRef) {
            this.functionType = FunctionType.SCALAR_CONVERSION;
            this.arity = PromqlFunctionArity.ONE;
            this.builder = (source, target, ctx, extraParams) -> ctorRef.apply(source, target);
            this.params = List.of(INSTANT_VECTOR);
            return this;
        }

        /**
         * Configures a label metadata-manipulation function ({@code label_replace}, {@code label_join}).
         * <p>
         * Unlike the other function families, these are not lowered through the generic {@link FunctionBuilder}: they resolve
         * into a dedicated logical node and are translated directly (see {@code ResolvePromqlFunctions} and
         * {@code MetadataManipulationFunction#translate}). This method therefore only records the metadata - arity, parameters,
         * and whether the trailing source-label parameter repeats - and installs a builder that fails fast if the generic path
         * is ever invoked for one of these functions.
         *
         * @param arity    accepted argument-count range ({@code label_replace} is fixed at 5; {@code label_join} is 3..N)
         * @param variadic whether the trailing parameter repeats an unbounded number of times ({@code label_join} sources)
         * @param params   parameter descriptors, with a single representative entry for the repeating parameter when variadic
         */
        public PromqlFunctionDefinition.Builder metadataManipulation(
            PromqlFunctionArity arity,
            boolean variadic,
            List<PromqlParamInfo> params
        ) {
            this.functionType = FunctionType.METADATA_MANIPULATION;
            this.arity = arity;
            this.variadic = variadic;
            this.params = params;
            this.builder = (source, target, ctx, extraParams) -> {
                throw new UnsupportedOperationException(
                    "metadata-manipulation functions are translated directly, not built via the generic function builder"
                );
            };
            return this;
        }

        /**
         * Configures a result-ordering function ({@code sort}, {@code sort_desc}).
         * <p>
         * These are not lowered through the generic {@link FunctionBuilder}: they resolve into a dedicated logical node
         * and ordering is injected by the result-ordering analyzer rule. This method therefore only records the metadata
         * and installs a builder that fails fast if the generic path is ever invoked.
         */
        public PromqlFunctionDefinition.Builder resultOrdering() {
            this.functionType = FunctionType.RESULT_ORDERING;
            this.arity = PromqlFunctionArity.ONE;
            this.params = List.of(INSTANT_VECTOR);
            this.builder = throwingResultOrderingBuilder();
            return this;
        }

        /**
         * Configures a label-based result-ordering function ({@code sort_by_label}, {@code sort_by_label_desc}).
         * Variadic in the label-name arguments after the instant vector. Like {@link #resultOrdering()}, these are not
         * lowered through the generic {@link FunctionBuilder}.
         */
        public PromqlFunctionDefinition.Builder resultOrderingByLabel() {
            this.functionType = FunctionType.RESULT_ORDERING;
            this.arity = new PromqlFunctionArity(1, Integer.MAX_VALUE);
            this.variadic = true;
            this.params = List.of(
                INSTANT_VECTOR,
                PromqlParamInfo.of("label", PromqlDataType.SCALAR, "Name of a label to sort by (repeatable).")
            );
            this.builder = throwingResultOrderingBuilder();
            return this;
        }

        private static FunctionBuilder throwingResultOrderingBuilder() {
            return (source, target, ctx, extraParams) -> {
                throw new UnsupportedOperationException(
                    "result-ordering functions are translated directly, not built via the generic function builder"
                );
            };
        }

        /**
         * Build the {@link PromqlFunctionDefinition} with the given primary name.
         */
        public PromqlFunctionDefinition name(String name) {
            return new PromqlFunctionDefinition(
                name,
                functionType,
                arity,
                variadic,
                builder,
                description,
                extendedDescription,
                params,
                examples,
                counterSupport,
                counterSupportSince,
                classicHistogramHandler,
                stdDivergence,
                stack
            );
        }
    }

}
