/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.capabilities.TelemetryAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.QlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.function.TimestampAware;
import org.elasticsearch.xpack.esql.expression.function.TimestampBoundsAware;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.AbstractTimeSeriesMetadataFunction;
import org.elasticsearch.xpack.esql.parser.promql.PromqlLogicalPlanBuilder;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MayNeedSnapshot;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryArithmetic;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryComparison;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryOperator;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinarySet;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorMatch;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LabelMatcher;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LiteralSelector;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.RangeSelector;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.Selector;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * Container plan for embedded PromQL queries.
 * Gets eliminated by the analyzer once the query is validated.
 * <p>
 * It may need a snapshot, because its operators can become joins that run a sub plan.
 */
public class PromqlCommand extends UnaryPlan
    implements
        TelemetryAware,
        TimestampAware,
        TimestampBoundsAware.OfLogicalPlan,
        MayNeedSnapshot {
    /**
     * The name of the column containing the step value (aka time bucket) in range queries.
     */

    public static final String TIME = "time";
    public static final String START = "start";
    public static final String END = "end";
    public static final String STEP = "step";
    public static final String BUCKETS = "buckets";
    public static final String SCRAPE_INTERVAL = "scrape_interval";
    public static final String RANGE = "range";
    public static final String INDEX = "index";
    public static final String DEFAULT_PROMQL_INDEX_PATTERN = "metrics-*";

    /**
     * Lets PromQL plans read and rewrite labels in {@code _timeseries} with the time series metadata functions. Off in a release
     * build until they are ready to ship; see {@link #enableTsMetaFunctions}.
     */
    public static final FeatureFlag TIMESERIES_METADATA_FUNCTIONS_FEATURE_FLAG = new FeatureFlag(
        "esql_promql_timeseries_metadata_functions"
    );

    public static final Set<String> PROMQL_ALLOWED_PARAMS = Set.of(TIME, START, END, STEP, BUCKETS, SCRAPE_INTERVAL, INDEX);

    /** Synthetic column tagging each merge branch with its position, used for left-preferring dedup. */
    private static final String BRANCH_COLUMN = "_branch";

    /** Synthetic column name for the materialised {@code @timestamp + offset} expression. */
    private static final String TIMESTAMP_COLUMN = "_timestamp";

    // TODO make configurable via lookback_delta parameter and (cluster?) setting
    // Prometheus selector lookback delta for plain instant selectors without an explicit [range].
    public static final Duration DEFAULT_LOOKBACK = Duration.ofMinutes(5);
    public static final int DEFAULT_PROMQL_BUCKETS = 100;

    private final LogicalPlan promqlPlan;
    private final Literal start;
    private final Literal end;
    private final Literal step;
    private final Literal buckets;
    private final Literal scrapeInterval;
    // TODO: this should be made available through the planner
    private final Expression timestamp;
    private final String valueColumnName;
    private final NameId valueId;
    private final NameId stepId;
    private volatile List<Attribute> output;

    // Range query constructor
    public PromqlCommand(
        Source source,
        LogicalPlan child,
        LogicalPlan promqlPlan,
        Literal start,
        Literal end,
        Literal step,
        Literal buckets,
        Literal scrapeInterval,
        String valueColumnName,
        Expression timestamp
    ) {
        this(source, child, promqlPlan, start, end, step, buckets, scrapeInterval, valueColumnName, new NameId(), new NameId(), timestamp);
    }

    // Full constructor
    public PromqlCommand(
        Source source,
        LogicalPlan child,
        LogicalPlan promqlPlan,
        Literal start,
        Literal end,
        Literal step,
        Literal buckets,
        Literal scrapeInterval,
        String valueColumnName,
        NameId valueId,
        NameId stepId,
        Expression timestamp
    ) {
        super(source, child);
        this.promqlPlan = promqlPlan;
        this.start = start;
        this.end = end;
        this.step = step;
        this.buckets = buckets;
        this.scrapeInterval = scrapeInterval;
        this.valueColumnName = valueColumnName;
        this.valueId = valueId;
        this.stepId = stepId;
        this.timestamp = timestamp;
    }

    @Override
    protected NodeInfo<PromqlCommand> info() {
        return NodeInfo.create(
            this,
            PromqlCommand::new,
            child(),
            promqlPlan(),
            start(),
            end(),
            step(),
            buckets(),
            scrapeInterval(),
            valueColumnName(),
            valueId(),
            stepId(),
            timestamp()
        );
    }

    @Override
    public PromqlCommand replaceChild(LogicalPlan newChild) {
        return new PromqlCommand(
            source(),
            newChild,
            promqlPlan(),
            start(),
            end(),
            step(),
            buckets(),
            scrapeInterval(),
            valueColumnName(),
            valueId(),
            stepId(),
            timestamp()
        );
    }

    public PromqlCommand withPromqlPlan(LogicalPlan newPromqlPlan) {
        if (newPromqlPlan == promqlPlan) {
            return this;
        }
        return new PromqlCommand(
            source(),
            child(),
            newPromqlPlan,
            start(),
            end(),
            step(),
            buckets(),
            scrapeInterval(),
            valueColumnName(),
            valueId(),
            stepId(),
            timestamp()
        );
    }

    /**
     * Bounds are only needed without an explicit time range, when {@code buckets} is specified or the expression uses
     * {@code absent}, which enumerates every evaluation step of the range. When {@code step} alone is set otherwise, the query
     * can proceed without start/end because the step directly defines the bucket size; {@link #postAnalysisVerification}
     * validates that case.
     */
    @Override
    public boolean needsTimestampBounds() {
        return hasTimeRange() == false && (buckets.value() != null || containsAbsent(promqlPlan()));
    }

    @Override
    public PromqlCommand withTimestampBounds(Literal start, Literal end) {
        return new PromqlCommand(
            source(),
            child(),
            promqlPlan(),
            start,
            end,
            step(),
            buckets(),
            scrapeInterval(),
            valueColumnName(),
            valueId(),
            stepId(),
            timestamp()
        );
    }

    @Override
    public boolean expressionsResolved() {
        return promqlPlan.resolved() && timestamp.resolved();
    }

    @Override
    public String telemetryLabel() {
        return "PROMQL";
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("serialization not supported");
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("serialization not supported");
    }

    public LogicalPlan promqlPlan() {
        return promqlPlan;
    }

    public Literal start() {
        return start;
    }

    public Literal end() {
        return end;
    }

    public Literal step() {
        return step;
    }

    /**
     * Number of buckets for auto-derived range-query bucket size.
     */
    public Literal buckets() {
        return buckets;
    }

    /**
     * The expected scrape interval used to derive implicit range selector windows.
     */
    public Literal scrapeInterval() {
        return scrapeInterval;
    }

    public boolean hasTimeRange() {
        return start.value() != null && end.value() != null;
    }

    public boolean isInstantQuery() {
        return step.value() == null && buckets.value() == null;
    }

    public boolean isRangeQuery() {
        return isInstantQuery() == false;
    }

    public String valueColumnName() {
        return valueColumnName;
    }

    public String stepColumnName() {
        return STEP;
    }

    /** Name of the synthetic column tagging each merge branch with its position, used for left-preferring dedup. */
    public String branchColumnName() {
        return BRANCH_COLUMN;
    }

    /** Name of the synthetic column materialising the offset-shifted {@code @timestamp + offset} evaluation time. */
    public String timestampColumnName() {
        return TIMESTAMP_COLUMN;
    }

    public NameId valueId() {
        return valueId;
    }

    public NameId stepId() {
        return stepId;
    }

    public ReferenceAttribute valueAttribute() {
        return new ReferenceAttribute(source(), null, valueColumnName, DataType.DOUBLE, Nullability.FALSE, valueId, false);
    }

    public ReferenceAttribute stepAttribute() {
        return new ReferenceAttribute(source(), null, stepColumnName(), DataType.DATETIME, Nullability.FALSE, stepId, false);
    }

    @Override
    public Expression timestamp() {
        return timestamp;
    }

    @Override
    public List<Attribute> output() {
        List<Attribute> result = output;
        if (result == null) {
            // Fill a local and publish it once: this field is shared by every thread that holds the plan.
            List<Attribute> additionalOutput = promqlPlan.output();
            result = new ArrayList<>(additionalOutput.size() + 2);
            result.add(valueAttribute());
            result.add(stepAttribute());
            result.addAll(additionalOutput);
            output = result;
        }
        return result;
    }

    @Override
    public int hashCode() {
        return Objects.hash(child(), promqlPlan, start, end, step, buckets, scrapeInterval, valueColumnName, valueId, stepId, timestamp);
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj)) {

            PromqlCommand other = (PromqlCommand) obj;
            return Objects.equals(child(), other.child())
                && Objects.equals(promqlPlan, other.promqlPlan)
                && Objects.equals(start, other.start)
                && Objects.equals(end, other.end)
                && Objects.equals(step, other.step)
                && Objects.equals(buckets, other.buckets)
                && Objects.equals(scrapeInterval, other.scrapeInterval)
                && Objects.equals(valueColumnName, other.valueColumnName)
                && Objects.equals(valueId, other.valueId)
                && Objects.equals(stepId, other.stepId)
                && Objects.equals(timestamp, other.timestamp);
        }

        return false;
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append(nodeName());
        sb.append(" start=[").append(renderLiteral(start, mapper));
        sb.append("] end=[").append(renderLiteral(end, mapper));
        sb.append("] step=[").append(renderLiteral(step, mapper));
        sb.append("] buckets=[").append(renderLiteral(buckets, mapper));
        sb.append("] scrape_interval=[").append(renderLiteral(scrapeInterval, mapper));
        sb.append("] valueColumnName=[").append(valueColumnName == null ? "null" : mapper.column(valueColumnName));
        sb.append("] promql=[<>\n");
        sb.append(promqlPlan.toString(format, mapper));
        sb.append("\n<>]]");
    }

    // Route the literal value through the mapper rather than appending it raw: identity is the raw
    // value (matching the prior rendering), anonymization an interned token. No identity branch.
    private static String renderLiteral(Literal lit, NodeStringMapper mapper) {
        return lit == null ? "null" : mapper.literal(lit.value(), lit.dataType());
    }

    @Override
    protected AttributeSet computeReferences() {
        // Ensures field resolution is aware of all attributes used in the PromQL plan.
        AttributeSet.Builder references = AttributeSet.builder();
        promqlPlan().forEachDown(lp -> references.addAll(lp.references()));
        return references.build();
    }

    @Override
    public void postAnalysisVerification(Failures failures) {
        throw new IllegalStateException(
            "PromqlCommand verification and translation should already have been completed: [" + sourceText() + "]"
        );
    }

    /**
     * Whether a translation may use the time series metadata functions: only with {@link #TIMESERIES_METADATA_FUNCTIONS_FEATURE_FLAG},
     * and only when every node, as of {@code minimumVersion}, knows them.
     */
    public static boolean enableTsMetaFunctions(TransportVersion minimumVersion) {
        return TIMESERIES_METADATA_FUNCTIONS_FEATURE_FLAG.isEnabled()
            && minimumVersion.supports(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN);
    }

    /**
     * Verifies the PromQL plan before translation. {@code roots} are the passthrough objects of the queried indices, below which
     * a field is a label of its name there, as {@code attributes.cpu} is {@code cpu}.
     */
    public void verify(Failures failures, int maxBranches, String limitSource, boolean enableTsMetaFunctions, List<String> roots) {
        LogicalPlan p = promqlPlan();
        boolean hasStep = step.value() != null;
        boolean hasRangeAndBuckets = start.value() != null && end.value() != null && buckets.value() != null;
        if (isInstantQuery() == false && hasStep == false && hasRangeAndBuckets == false) {
            failures.add(
                fail(
                    this,
                    "unable to create a bucket; provide either [{}] or all of [{}], [{}], and [{}] [{}]",
                    "step",
                    "start",
                    "end",
                    "buckets",
                    sourceText()
                )
            );
            return;
        }

        if (p instanceof RangeSelector && isRangeQuery()) {
            failures.add(
                fail(p, "invalid expression type \"range vector\" for range query, must be scalar or instant vector", p.sourceText())
            );
        } else if (p instanceof RangeSelector) {
            // Prometheus answers an instant query over a range vector with a matrix of the raw samples in the window;
            // nothing translates a range vector as such yet, so reject it here rather than fail in the optimizer.
            failures.add(fail(p, "range vector results are not supported at this time [{}]", p.sourceText()));
        }

        // Validate entire plan
        // UNION set operators that form a contiguous chain from the root (e.g. `(a or b) or c`) are all
        // considered "top-level": they are flattened into a single UnionAll during translation.
        Set<VectorBinarySet> topLevelUnions = flattensUnion(enableTsMetaFunctions)
            ? collectTopLevelUnionChain(p, enableTsMetaFunctions)
            : Set.of();
        if (topLevelUnions.isEmpty() == false) {
            // A connected chain of U union nodes has U+1 leaf operands (branches), which the translator combines
            // into a single UnionAll. Reject chains exceeding the UnionAll branch limit with a clear message here
            // rather than failing later during translation.
            int branchCount = topLevelUnions.size() + 1;
            if (branchCount > maxBranches) {
                failures.add(
                    fail(
                        p,
                        "PromQL set operator [or] supports up to [{}] operands, got [{}], exceeding the limit set by the {}",
                        maxBranches,
                        branchCount,
                        limitSource
                    )
                );
            }
        }
        if (enableTsMetaFunctions) {
            // An or outside the top-level chain reads its left operand twice: as itself and as what its right operand is
            // matched against. Nested on the left, the copies multiply, so they are capped like the branches of a chain.
            long copies = operandCopies(p, topLevelUnions);
            if (copies > maxBranches) {
                failures.add(
                    fail(
                        p,
                        "PromQL set operator [or] reads an operand up to [{}] times, got [{}], exceeding the limit set by the {}",
                        maxBranches,
                        copies,
                        limitSource
                    )
                );
            }
        }
        Holder<Boolean> root = new Holder<>(true);
        p.forEachDown(lp -> {
            switch (lp) {
                case Selector s -> {
                    // Every `__name__` matcher, not only the last: the parser takes the metric from the first one, so a
                    // `{__name__!="m",__name__="n"}` would otherwise pass and read `m`.
                    boolean regexName = false;
                    boolean negativeName = false;
                    for (LabelMatcher matcher : s.labelMatchers().matchers()) {
                        if (LabelMatcher.NAME.equals(matcher.name())) {
                            regexName |= matcher.matcher().isRegex();
                            negativeName |= matcher.matcher() == LabelMatcher.Matcher.NEQ;
                        }
                    }
                    if (regexName) {
                        failures.add(fail(s, "regex label selectors on __name__ are not supported at this time [{}]", s.sourceText()));
                    }
                    // `{__name__!="m"}` selects every metric but `m`; a selector reads exactly one metric field here
                    if (negativeName) {
                        failures.add(fail(s, "negative label selectors on __name__ are not supported at this time [{}]", s.sourceText()));
                    }
                    if (s.series() == null) {
                        failures.add(fail(s, "__name__ label selector is required at this time [{}]", s.sourceText()));
                    }
                    if (s.evaluation() != null) {
                        // Only constant per-selector time shift is supported at the moment.
                        // TODO(sidosera): Support heterogeneous offset on binary operators.
                        // https://github.com/elastic/elasticsearch/issues/158184
                        if (s.evaluation().at().value() != null) {
                            failures.add(fail(s, "@ modifiers are not supported at this time [{}]", s.sourceText()));
                        }
                    }
                }
                case CountValuesAggregate countValues -> {
                    verifyAcrossSeriesAggregate(countValues, failures, enableTsMetaFunctions);
                    verifyCountValues(countValues, failures);
                }
                case AcrossSeriesAggregate agg -> verifyAcrossSeriesAggregate(agg, failures, enableTsMetaFunctions);
                case AcrossSeriesReduction reduction -> {
                    for (Attribute grouping : reduction.groupings()) {
                        checkBuiltInColumnCollision(reduction, PromqlLabels.labelName(grouping), failures);
                    }
                }
                case HistogramFunctionCall histogram -> {
                    LogicalPlan buckets = histogram.child();
                    // Regrouping by every label but `le` needs the labels as named columns. A reduction or a WITHOUT over
                    // raw series keeps them packed in one `_timeseries` column instead.
                    // With the time series metadata functions the packing of every label but `le` derives from the series' one.
                    if (enableTsMetaFunctions == false
                        && hasConcreteLabels(buckets) == false
                        && (usesReduction(buckets) || usesWithoutGrouping(buckets))) {
                        failures.add(
                            fail(
                                histogram,
                                "{} over topk, bottomk, limitk, limit_ratio or a WITHOUT aggregate is not supported at this time "
                                    + "unless the input is first aggregated with BY [{}]",
                                histogram.functionName(),
                                histogram.sourceText()
                            )
                        );
                    }
                }
                case PromqlFunctionCall functionCall -> {
                    // sort and sort_desc below the top level pass their input through; AddPromqlResultOrder orders the result
                    // where the order they give survives. Like the other shapes lifted with the time series metadata functions, they
                    // are accepted only where every node knows those. sort_by_label and sort_by_label_desc stay at the top level.
                    if (functionCall instanceof ResultOrderingFunction
                        && root.get() == false
                        && (enableTsMetaFunctions == false || functionCall instanceof SortByLabelFunction)) {
                        failures.add(
                            fail(
                                lp,
                                "[{}] is only supported at the top-level at this time [{}]",
                                functionCall.functionName(),
                                lp.sourceText()
                            )
                        );
                    }
                    if (functionCall instanceof AbsentFunction absent) {
                        verifyAbsent(absent, failures);
                    }
                }
                case ScalarFunction scalarFunction -> {
                    // ok
                }
                case VectorBinaryOperator binaryOperator -> {
                    binaryOperator.children().forEach(child -> {
                        if (child instanceof RangeSelector) {
                            failures.add(
                                fail(child, "binary expression must contain only scalar and instant vector types", child.sourceText())
                            );
                        }
                    });
                    if (binaryOperator instanceof VectorBinarySet == false && combinesAbsentWithSourceData(binaryOperator)) {
                        // Such an operator fuses both operands into one aggregate or joins them, neither of which can take an
                        // operand that is translated as an anti join.
                        failures.add(
                            fail(
                                lp,
                                "[absent] as an operand of a binary operator whose other operand reads data is not supported at this "
                                    + "time [{}]",
                                lp.sourceText()
                            )
                        );
                        return;
                    }
                    if (binaryOperator instanceof VectorBinarySet == false
                        && binaryOperator.match() != VectorMatch.NONE
                        && EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled() == false) {
                        failures.add(fail(lp, "PromQL vector matching is not enabled in this build [{}]", lp.sourceText()));
                        return;
                    }
                    if (enableTsMetaFunctions && matchesOnMetricName(binaryOperator.match(), roots)) {
                        // Only an index that stores the metric name as a dimension, as Prometheus remote write does, holds
                        // __name__ in its time series metadata. Elsewhere it is absent on both sides, so different metrics
                        // would match.
                        failures.add(fail(lp, "vector matching on [__name__] is not supported [{}]", lp.sourceText()));
                        return;
                    }
                    // The on(...) and group_x(...) labels surface as output columns.
                    VectorMatch match = binaryOperator.match();
                    Stream.concat(
                        match.filter() == VectorMatch.Filter.ON ? match.filterLabels().stream() : Stream.of(),
                        match.groupingLabels().stream()
                    ).map(PromqlLabels::labelName).distinct().forEach(label -> checkBuiltInColumnCollision(lp, label, failures));
                    if (binaryOperator instanceof VectorBinarySet == false
                        && binaryOperator.hasMismatchedLabelSets()
                        && EsqlCapabilities.Cap.PROMQL_VECTOR_MATCHING_V0.isEnabled() == false) {
                        // Default matching between different label sets translates as a join too.
                        failures.add(
                            fail(
                                lp,
                                "binary operations between vectors with mismatched grouping keys are not yet supported [{}]",
                                lp.sourceText()
                            )
                        );
                        return;
                    }
                    if (binaryOperator instanceof VectorBinaryArithmetic || binaryOperator instanceof VectorBinaryComparison) {
                        boolean scalarOperand = PromqlPlan.returnsScalar(binaryOperator.left())
                            || PromqlPlan.returnsScalar(binaryOperator.right());
                        // An unmatched operator over a vector-match result also translates as a join (default
                        // matching on all shared labels), so it inherits the same operand requirements.
                        boolean joinComposed = scalarOperand == false
                            && (containsVectorMatch(binaryOperator.left()) || containsVectorMatch(binaryOperator.right()));
                        if (binaryOperator.match() != VectorMatch.NONE && scalarOperand) {
                            failures.add(fail(lp, "vector matching only allowed between instant vectors [{}]", lp.sourceText()));
                        } else if (enableTsMetaFunctions == false
                            && (binaryOperator.match() != VectorMatch.NONE || joinComposed)
                            && (hasConcreteLabels(binaryOperator.left()) == false || hasConcreteLabels(binaryOperator.right()) == false)) {
                                // TODO: Materialize match keys from runtime-defined labels.
                                // https://github.com/elastic/elasticsearch/issues/157669
                                // Operand shapes that produce them: without aggregations (#157671), label functions (#157672).
                                failures.add(fail(lp, "vector matching requires operands with concrete label sets [{}]", lp.sourceText()));
                            } else if (enableTsMetaFunctions == false
                                && scalarOperand == false
                                && pairsMetricsInSeparateSeries(binaryOperator)) {
                                    // Implicit ignoring(__name__) over opaque operands needs runtime-defined match keys, which only the
                                    // time series metadata functions provide, so this stays unsupported on older versions.
                                    failures.add(
                                        fail(
                                            lp,
                                            "binary operations between different metrics require aggregating both operands by the "
                                                + "labels to match on, such as sum by (instance) (a) / sum by (instance) (b) [{}]",
                                            lp.sourceText()
                                        )
                                    );
                                }
                    }
                    if (binaryOperator instanceof VectorBinaryComparison comp) {
                        // With the time series metadata functions a comparison filters in place or joins like any operator.
                        if (comp.match() == VectorMatch.NONE && root.get() == false && enableTsMetaFunctions == false) {
                            failures.add(
                                fail(lp, "comparison operators are only supported at the top-level at this time [{}]", lp.sourceText())
                            );
                        }
                        if (comp.match() == VectorMatch.NONE
                            && comp.right() instanceof LiteralSelector == false
                            && enableTsMetaFunctions == false) {
                            failures.add(
                                fail(
                                    lp,
                                    "comparison operators with non-literal right-hand side are not supported at this time [{}]",
                                    lp.sourceText()
                                )
                            );
                        }
                        if (comp.boolMode() == false && PromqlPlan.returnsScalar(comp.left()) && PromqlPlan.returnsScalar(comp.right())) {
                            failures.add(fail(comp, "Comparisons [{}] between scalars must use the BOOL modifier", comp.op()));
                        }
                    }
                    if (binaryOperator instanceof VectorBinarySet setOp) {
                        verifySetOperator(failures, setOp, topLevelUnions.contains(setOp), enableTsMetaFunctions);
                    }
                    boolean labelMatched = binaryOperator.match().filter() != VectorMatch.Filter.NONE;
                    if (labelMatched == false
                        && enableTsMetaFunctions == false
                        && (usesWithoutGrouping(binaryOperator.left()) || usesWithoutGrouping(binaryOperator.right()))) {
                        // TODO: Support WITHOUT-grouped operands in binary expressions.
                        // https://github.com/elastic/elasticsearch/issues/145308
                        failures.add(fail(lp, "binary expressions with WITHOUT are not supported at this time [{}]", lp.sourceText()));
                    }
                    // With the time series metadata functions operands that cannot share one aggregate join, see sharesAggregate.
                    if (enableTsMetaFunctions == false
                        && hasSourceBackedExpression(binaryOperator.left())
                        && hasSourceBackedExpression(binaryOperator.right())) {
                        String limit = sourceBackedLimit(binaryOperator);
                        if (limit != null) {
                            failures.add(fail(binaryOperator, limit, binaryOperator.sourceText()));
                        }
                    } else if (enableTsMetaFunctions == false
                        && binaryOperator instanceof VectorBinarySet == false
                        && binaryOperator.match() == VectorMatch.NONE
                        && (pairsCountValuesWithRawOperand(binaryOperator.left(), binaryOperator.right())
                            || pairsCountValuesWithRawOperand(binaryOperator.right(), binaryOperator.left()))) {
                                failures.add(
                                    fail(
                                        binaryOperator,
                                        "binary operations between an aggregated and a raw vector are not supported at this time [{}]",
                                        binaryOperator.sourceText()
                                    )
                                );
                            }
                    // Arithmetic/comparison binary operators merge both source-backed operands into a single
                    // TimeSeriesAggregate (one shared time bucket and timestamp), which cannot represent two
                    // different offsets. `or` (UNION) translates to independent branches, so per-branch offsets
                    // are fine and excluded here.
                    if (binaryOperator instanceof VectorBinarySet == false
                        && enableTsMetaFunctions == false
                        && hasSourceBackedExpression(binaryOperator.left())
                        && hasSourceBackedExpression(binaryOperator.right())
                        && collectAllOffsetsForBranch(binaryOperator).size() > 1) {
                        // TODO: Support different offsets in binary operator operands.
                        // https://github.com/elastic/elasticsearch/issues/158184
                        failures.add(
                            fail(lp, "binary expressions with different offsets are not supported at this time [{}]", lp.sourceText())
                        );
                    }
                }
                case PlaceholderRelation placeholderRelation -> {
                    // ok
                }
                default -> failures.add(
                    fail(lp, "{} queries are not supported at this time [{}]", lp.getClass().getSimpleName(), lp.sourceText())
                );
            }
            root.set(false);
        });

        verifyMetadataManipulationPlacement(p, null, failures, enableTsMetaFunctions, roots);
    }

    /**
     * Enforces the supported scope for {@code label_replace}/{@code label_join}: because a derived label is materialized as a
     * concrete column (never by rewriting the series-identity blob), it must either be consumed by an enclosing
     * {@code by(...)} aggregation, or merely add a new label to an identity that an enclosed {@code by(...)} aggregation has
     * already reduced to concrete columns (see {@link #identitySource} and {@link #overwritesLabel}), or relabel the single
     * series of an enclosed {@code absent}, whose labels are constant columns. Walking down the plan, each relabel
     * is checked against the nearest enclosing <i>identity consumer</i> - the aggregate, reduction, or binary operator whose
     * output identity it would feed. An {@link AcrossSeriesAggregate} with {@link AcrossSeriesAggregate.Grouping#BY} always
     * consumes it; a bare (non-aggregated) call or an {@link AcrossSeriesReduction} only when the relabel refines an
     * aggregated identity; a {@code without(...)} grouping or a binary operator would require identity-blob rewriting and is
     * rejected.
     * <p>
     * A relabel rewrites the time series metadata too where every node knows the time series metadata functions, so it may then
     * sit anywhere and overwrite a label.
     *
     * @param consumer the nearest enclosing identity consumer for a relabel at this position, or {@code null} at the root
     * @param enableTsMetaFunctions whether the translation may use the time series metadata functions
     */
    private void verifyMetadataManipulationPlacement(
        LogicalPlan node,
        LogicalPlan consumer,
        Failures failures,
        boolean enableTsMetaFunctions,
        List<String> roots
    ) {
        if (node instanceof MetadataManipulationFunction relabel) {
            checkRelabelConsumer(relabel, consumer, failures, enableTsMetaFunctions, roots);
            // A relabel passes identity through unchanged, so a nested relabel is consumed by the same enclosing consumer.
            verifyMetadataManipulationPlacement(relabel.child(), consumer, failures, enableTsMetaFunctions, roots);
            return;
        }
        // A relabel appearing beneath an identity-consuming node (see PromqlPlan#isIdentityTransparent) is consumed by it;
        // identity-transparent nodes (and any non-PromqlPlan node such as a relation) keep the parent's consumer.
        LogicalPlan childConsumer = node instanceof PromqlPlan promqlPlan && promqlPlan.isIdentityTransparent() == false ? node : consumer;
        for (LogicalPlan child : node.children()) {
            verifyMetadataManipulationPlacement(child, childConsumer, failures, enableTsMetaFunctions, roots);
        }
    }

    private void checkRelabelConsumer(
        MetadataManipulationFunction relabel,
        LogicalPlan consumer,
        Failures failures,
        boolean enableTsMetaFunctions,
        List<String> roots
    ) {
        if (enableTsMetaFunctions) {
            // The label a destination names: written below the prefix of the stored labels or below a passthrough object of the
            // source, as labels.pod or attributes.cpu, it names pod or cpu, as the time series metadata hold them.
            String destination = AbstractTimeSeriesMetadataFunction.labelName(PromqlLabels.labelName(relabel.destination().name()), roots);
            // Under a `by(...)` aggregation the derived label is grouped on or dropped; elsewhere it may reach the output.
            boolean underBy = consumer instanceof AcrossSeriesAggregate by && by.grouping() == AcrossSeriesAggregate.Grouping.BY;
            if (underBy == false) {
                checkBuiltInColumnCollision(relabel, destination, failures);
            }
            // A destination written with the prefix of the stored labels names the label without it, and the result would
            // show it under the written name: where the operand may hold that label, the query has to name it. A `by(...)`
            // grouping on that label would group on the relabeled one, where Prometheus groups on the label it held.
            String written = relabel.destination().name();
            // A grouping names a label as a destination does, with or without the prefix or the root: by (attributes.cpu) is cpu.
            boolean shown = underBy == false
                || ((AcrossSeriesAggregate) consumer).groupings()
                    .stream()
                    .anyMatch(g -> AbstractTimeSeriesMetadataFunction.labelName(PromqlLabels.labelName(g), roots).equals(destination));
            if (written.equals(destination) == false
                && shown
                && (overwritesLabel(relabel, destination)
                    || storesLabel(destination)
                    || storesLabel(destination, roots)
                    || mayPackLabel(relabel.child(), destination))) {
                failures.add(
                    fail(
                        relabel,
                        "destination [{}] in call to function [{}] names the label [{}] of its operand, write it as [{}] [{}]",
                        written,
                        relabel.definition().name(),
                        destination,
                        destination,
                        relabel.sourceText()
                    )
                );
            }
            // The destination is a column of the relabeled table, beside its time series metadata and the keys derived from it, and
            // of the command's output, beside the tag of a merge branch. Named like the timestamp field it would shadow it.
            if (TranslationContext.isReserved(destination)
                || BRANCH_COLUMN.equals(destination)
                || timestamp instanceof NamedExpression time && time.name().equals(destination)) {
                failures.add(
                    fail(
                        relabel,
                        "label [{}] in call to function [{}] collides with a reserved column [{}] [{}]",
                        destination,
                        relabel.definition().name(),
                        destination,
                        relabel.sourceText()
                    )
                );
            }
            return;
        }
        String name = relabel.definition().name();
        if (consumer instanceof AcrossSeriesAggregate agg) {
            if (agg.grouping() == AcrossSeriesAggregate.Grouping.BY) {
                return;
            }
            String reason = agg.grouping() == AcrossSeriesAggregate.Grouping.WITHOUT
                ? "with a `without(...)` grouping"
                : "without a `by(...)` grouping";
            failures.add(
                fail(
                    relabel,
                    "[{}] is only supported inside a `by(...)` aggregation, but was used {} [{}]",
                    name,
                    reason,
                    relabel.sourceText()
                )
            );
            return;
        }
        if (consumer instanceof VectorBinaryOperator) {
            failures.add(
                fail(
                    relabel,
                    "[{}] is only supported inside a `by(...)` aggregation, but was used as an operand of a binary operator [{}]",
                    name,
                    relabel.sourceText()
                )
            );
            return;
        }
        // No consumer (top-level) or a topk-style reduction: the relabel is supported when it merely adds a new label to an
        // identity that an enclosed `by(...)` aggregation has already reduced to concrete columns.
        String position = consumer instanceof PromqlFunctionCall call ? "under [" + call.functionName() + "]" : "as a top-level expression";
        LogicalPlan identitySource = identitySource(relabel.child());
        if (identitySource instanceof AcrossSeriesAggregate agg
            && (agg.grouping() == AcrossSeriesAggregate.Grouping.BY || agg instanceof CountValuesAggregate)) {
            // Compare by label name, not attribute name: a destination written as `labels.pod` names the same label as the
            // aggregation's `pod`, which is how the analyzer shadows it and how translation resolves it.
            String destination = PromqlLabels.labelName(relabel.destination());
            if (overwritesLabel(relabel, destination)) {
                String source = agg instanceof CountValuesAggregate ? "[" + agg.definition().name() + "]" : "a `by(...)` aggregation";
                failures.add(
                    fail(
                        relabel,
                        "[{}] used {} over {} must add a new label, but destination [{}] overwrites a label of the aggregation [{}]",
                        name,
                        position,
                        source,
                        destination,
                        relabel.sourceText()
                    )
                );
                return;
            }
            // On this path the derived label is not consumed by a grouping but becomes an output column of its own, so
            // it must be checked against the built-in output columns just like a `by(...)` label.
            checkBuiltInColumnCollision(relabel, destination, failures);
            return;
        }
        if (identitySource instanceof AbsentFunction) {
            // `absent` yields at most one series, whose labels are constant columns, so unlike a `by(...)` aggregation it
            // may also have one of its labels overwritten: no two series can collapse onto one label set.
            checkBuiltInColumnCollision(relabel, PromqlLabels.labelName(relabel.destination()), failures);
            return;
        }
        failures.add(
            fail(
                relabel,
                "[{}] is only supported inside a `by(...)` aggregation or over the result of one or of [absent], "
                    + "but was used {} over {} [{}]",
                name,
                position,
                describeIdentitySource(identitySource),
                relabel.sourceText()
            )
        );
    }

    private void verifyAcrossSeriesAggregate(AcrossSeriesAggregate agg, Failures failures, boolean enableTsMetaFunctions) {
        if (enableTsMetaFunctions == false
            && agg.grouping() == AcrossSeriesAggregate.Grouping.WITHOUT
            && usesWithoutGrouping(agg.child())) {
            failures.add(fail(agg, "nested WITHOUT over WITHOUT is not supported at this time [{}]", agg.sourceText()));
        }
        // Reject labels whose name collides with a built-in output column.
        // If this proves too restrictive, we could add an option to rename the built-in step column.
        for (Attribute grouping : agg.groupings()) {
            checkBuiltInColumnCollision(agg, PromqlLabels.labelName(grouping), failures);
        }
        if (enableTsMetaFunctions
            && agg.grouping() == AcrossSeriesAggregate.Grouping.BY
            && agg.groupings().stream().anyMatch(grouping -> LabelMatcher.NAME.equals(PromqlLabels.labelName(grouping)))
            && holdsUnionOfMetrics(agg.child())) {
            // The branches give their series the names of their metrics, but a source need not hold __name__, and where it
            // holds none the grouping is nullified before translation: the groups would split under one label set, {}, which
            // no Prometheus vector holds.
            failures.add(
                fail(agg, "grouping by __name__ over an or of different metrics is not supported at this time [{}]", agg.sourceText())
            );
        }
    }

    /**
     * Whether the series of {@code operand} carry the names of an {@code or} of operands with different metric names, where
     * they carry none that {@link PromqlLabels#metricName} can tell. Each such {@code or} stands in as one of its named
     * operands: where that name reaches {@code operand}, the branches' names do too; a node that drops the name, as an
     * aggregate or {@code abs} does, keeps them from it.
     */
    public static boolean holdsUnionOfMetrics(LogicalPlan operand) {
        return PromqlLabels.metricName(operand) == null
            && PromqlLabels.metricName(operand.transformUp(VectorBinarySet.class, PromqlCommand::namedOperand)) != null;
    }

    /** An {@code or} of operands with different metric names as one of its operands with a name, any other set operator as is. */
    private static LogicalPlan namedOperand(VectorBinarySet set) {
        if (set.op() != VectorBinarySet.SetOp.UNION) {
            return set;
        }
        String left = PromqlLabels.metricName(set.left());
        if (Objects.equals(left, PromqlLabels.metricName(set.right()))) {
            return set;
        }
        return left != null ? set.left() : set.right();
    }

    /**
     * Rejects the {@code count_values} shapes that are not supported yet: a {@code without(...)} grouping, whose output keeps
     * the opaque series identity the value label would have to be added to, and a value label that names a column the command
     * reserves - the step or value column, or {@code _timeseries}, which the Prometheus response format reads as the
     * series' label set.
     */
    private void verifyCountValues(CountValuesAggregate agg, Failures failures) {
        String name = agg.definition().name();
        if (agg.grouping() == AcrossSeriesAggregate.Grouping.WITHOUT) {
            failures.add(fail(agg, "function [{}] is not yet supported with [{}] [{}]", name, agg.grouping(), agg.sourceText()));
            return;
        }
        String label = PromqlLabels.labelName(agg.valueLabel());
        checkBuiltInColumnCollision(agg, label, failures);
        if (MetadataAttribute.isTimeSeriesAttributeName(label)) {
            failures.add(
                fail(agg, "label [{}] in call to function [{}] collides with a reserved column [{}]", label, name, agg.sourceText())
            );
        }
    }

    /**
     * Whether {@code countValues} contains a {@code count_values} aggregation and {@code other} is a vector without a
     * concrete label set. Without the time series metadata functions such an operator translates as a join, which matches
     * operands on their label columns. With them it matches on the operands' time series metadata.
     */
    private static boolean pairsCountValuesWithRawOperand(LogicalPlan countValues, LogicalPlan other) {
        return CountValuesAggregate.usesCountValues(countValues)
            && PromqlPlan.returnsScalar(other) == false
            && hasConcreteLabels(other) == false;
    }

    /**
     * Rejects a label that would surface as an output column under the same name as one of the command's built-in output
     * columns - the step column or the value column - since the two would end up as duplicate output attributes and fail
     * in the optimizer rather than with a client error. {@code labelName} is the PromQL label name (see
     * {@link PromqlLabels#labelName}), so a passthrough-prefixed {@code labels.step} is caught as well.
     */
    private void checkBuiltInColumnCollision(LogicalPlan node, String labelName, Failures failures) {
        for (String builtIn : List.of(stepColumnName(), valueColumnName())) {
            if (builtIn.equals(labelName)) {
                failures.add(
                    fail(node, "label [{}] collides with the built-in [{}] output column [{}]", labelName, builtIn, node.sourceText())
                );
            }
        }
    }

    /**
     * The node that produces {@code plan}'s series identity: the nearest non-identity-transparent node (see
     * {@link PromqlPlan#isIdentityTransparent}) below, or {@code null} when the walk reaches raw series without passing one.
     * <p>
     * A relabel over an aggregate is only correct when this is a {@code by(...)} aggregation: that both makes the label set
     * enumerable (an unaggregated vector still carries the opaque {@code _timeseries} identity) and materializes the source
     * labels as columns the derived expression can read. An {@code absent} qualifies as well, since its labels are constant
     * columns of a single series. A binary operator or a {@code topk}-style reduction reshapes
     * identity in ways that do not leave the relabel's source labels readable as columns.
     */
    private static LogicalPlan identitySource(LogicalPlan plan) {
        LogicalPlan node = plan;
        while (node instanceof PromqlPlan promqlPlan) {
            if (promqlPlan.isIdentityTransparent() == false) {
                return node;
            }
            if (node.children().size() != 1) {
                return null;
            }
            node = node.children().get(0);
        }
        return null;
    }

    /**
     * A human-readable name for an {@link #identitySource} in a verification failure. Only called for the sources that
     * {@link #checkRelabelConsumer} rejects, so neither a {@code by(...)} aggregation nor {@code absent} reaches this method.
     */
    private static String describeIdentitySource(LogicalPlan identitySource) {
        return switch (identitySource) {
            case null -> "raw (non-aggregated) series";
            case AcrossSeriesAggregate agg -> switch (agg.grouping()) {
                case WITHOUT -> "a `without(...)` aggregation";
                case NONE -> "an aggregation without a `by(...)` grouping";
                case BY -> throw new AssertionError("a relabel over a `by(...)` aggregation is accepted before reaching here");
            };
            case AbsentFunction absent -> throw new AssertionError("a relabel over [absent] is accepted before reaching here");
            case AcrossSeriesReduction reduction -> "[" + reduction.definition().name() + "]";
            case VectorBinaryOperator binaryOperator -> "a binary operator";
            // These are the only nodes for which PromqlPlan#isIdentityTransparent returns false, so identitySource never
            // yields anything else.
            default -> throw new AssertionError("unexpected identity source [" + identitySource.nodeName() + "]");
        };
    }

    /**
     * Whether the relabel's destination (given as a PromQL label name, see {@link PromqlLabels#labelName}) names a label its
     * input already carries. The derived value is a function of the input's labels, so adding a new label strictly refines
     * the identity - series that differ before the relabel still differ after it - whereas overwriting one can collapse two
     * series onto a shared label set and would need Prometheus' duplicate-label-set handling.
     */
    private static boolean overwritesLabel(MetadataManipulationFunction relabel, String destination) {
        for (Attribute label : relabel.child().output()) {
            if (PromqlLabels.labelName(label).equals(destination)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Set operators ({@code and}/{@code or}/{@code unless}) are only partially supported. Phase 1 allows the
     * {@code or} (UNION) operator when it appears at the top level of the expression and both operands are
     * instant vectors. The failures here fall into two categories:
     * <ul>
     *   <li>Scalar operands are illegal for set operators in PromQL itself, not just in our implementation. We
     *       mirror Prometheus' wording ({@code set operator "or" not allowed in binary scalar expression}) and
     *       check it first, so the message does not falsely imply the shape might be supported later.</li>
     *   <li>Unsupported {@code and}/{@code unless} operators and non-top-level {@code or} are genuine current
     *       implementation limitations, flagged with "at this time".</li>
     * </ul>
     */
    private static void verifySetOperator(
        Failures failures,
        VectorBinarySet setOp,
        boolean isTopLevelUnion,
        boolean enableTsMetaFunctions
    ) {
        if (returnsScalar(setOp.left(), enableTsMetaFunctions) || returnsScalar(setOp.right(), enableTsMetaFunctions)) {
            failures.add(fail(setOp, "set operator \"{}\" not allowed in binary scalar expression", setOp.op().keyword()));
            return;
        }
        if (setOp.op() != VectorBinarySet.SetOp.UNION) {
            // and/unless match on the operands' time series metadata.
            if (enableTsMetaFunctions == false) {
                failures.add(fail(setOp, "set operator [{}] is not supported at this time [{}]", setOp.op().keyword(), setOp.sourceText()));
            }
            return;
        }
        if (enableTsMetaFunctions) {
            // or keeps the right series no left one matches: a union of the left operand and the right unless the left.
            return;
        }
        if (setOp.match() != VectorMatch.NONE) {
            // TODO: Support or with on/ignoring modifiers.
            // https://github.com/elastic/elasticsearch/issues/158181
            failures.add(fail(setOp, "set operator [or] with on/ignoring is not supported at this time [{}]", setOp.sourceText()));
        } else if (isTopLevelUnion == false) {
            // TODO: Support or below the top level.
            // https://github.com/elastic/elasticsearch/issues/158182
            failures.add(fail(setOp, "set operator [or] is only supported at the top-level at this time [{}]", setOp.sourceText()));
        }
    }

    /**
     * Whether the operand of a set operator is a scalar. With the time series metadata functions its type alone tells, as it does
     * for Prometheus, which rejects the operand when it parses the query: an operand over a metric no index maps stays
     * unresolved until the analyzer nulls the metric, and is a scalar all the same. Without them only a resolved operand
     * counts, as it did before them.
     */
    private static boolean returnsScalar(LogicalPlan operand, boolean enableTsMetaFunctions) {
        return enableTsMetaFunctions ? PromqlPlan.getType(operand) == PromqlDataType.SCALAR : PromqlPlan.returnsScalar(operand);
    }

    /**
     * Collects the {@link VectorBinarySet} UNION nodes that form a contiguous chain starting at the plan root.
     * PromQL {@code or} is left-associative, so {@code a or b or c} parses to {@code (a or b) or c}; explicit
     * parentheses can also produce right-nested chains. All such union nodes are flattened into a single
     * {@code UnionAll} during translation, so the verifier treats them all as top-level. With the time series metadata functions
     * an {@code or} with matching modifiers is a branch of its own and ends the chain. Without them it is rejected where it
     * stands and the chain goes on through it, as it did before they existed: the nodes below it are no problem of their own.
     */
    private static Set<VectorBinarySet> collectTopLevelUnionChain(LogicalPlan p, boolean enableTsMetaFunctions) {
        // By identity: an `or` equal to one of the chain but below a function, as in `(a or b) or abs(a or b)`, is not part
        // of it, and each of two equal `or`s in the chain counts toward the operand limit.
        Set<VectorBinarySet> chain = Collections.newSetFromMap(new IdentityHashMap<>());
        collectTopLevelUnionChain(p, enableTsMetaFunctions, chain);
        return chain;
    }

    private static void collectTopLevelUnionChain(LogicalPlan p, boolean enableTsMetaFunctions, Set<VectorBinarySet> chain) {
        if (p instanceof VectorBinarySet setOp
            && setOp.op() == VectorBinarySet.SetOp.UNION
            && (enableTsMetaFunctions == false || setOp.match() == VectorMatch.NONE)) {
            chain.add(setOp);
            collectTopLevelUnionChain(setOp.left(), enableTsMetaFunctions, chain);
            collectTopLevelUnionChain(setOp.right(), enableTsMetaFunctions, chain);
        }
    }

    /**
     * The most times the translation reads one operand of {@code plan}: twice the left operand of an {@code or} outside the
     * flattened top-level chain, once any other.
     */
    private static long operandCopies(LogicalPlan plan, Set<VectorBinarySet> flattened) {
        if (plan instanceof VectorBinarySet setOp && setOp.op() == VectorBinarySet.SetOp.UNION && flattened.contains(setOp) == false) {
            // saturates far below overflow, which a deep enough nesting would otherwise reach
            long left = Math.min(2 * operandCopies(setOp.left(), flattened), 1L << 32);
            return Math.max(left, operandCopies(setOp.right(), flattened));
        }
        long copies = 1;
        for (LogicalPlan child : plan.children()) {
            copies = Math.max(copies, operandCopies(child, flattened));
        }
        return copies;
    }

    /** Whether {@code plan} reads the source, rather than computing from constants alone. */
    public static boolean hasSourceBackedExpression(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof Selector && (p instanceof LiteralSelector) == false);
    }

    /** A scalar reading no source: a literal, {@code time()}, {@code pi()}, or arithmetic over those. */
    public static boolean isConstantScalar(LogicalPlan plan) {
        return PromqlPlan.returnsScalar(plan) && hasSourceBackedExpression(plan) == false;
    }

    /**
     * {@code absent} returns a value at the evaluation steps where its argument has no element, so the steps must be
     * enumerable from the command's time range rather than from the data.
     */
    private void verifyAbsent(AbsentFunction absent, Failures failures) {
        if (hasTimeRange() == false) {
            failures.add(
                fail(
                    absent,
                    "[absent] requires a time range ([start] and [end], [time], or a @timestamp range filter) at this time [{}]",
                    absent.sourceText()
                )
            );
        }
        for (Attribute label : absent.output()) {
            checkBuiltInColumnCollision(absent, label.name(), failures);
        }
    }

    private static boolean combinesAbsentWithSourceData(VectorBinaryOperator binaryOperator) {
        return (containsAbsent(binaryOperator.left()) && hasSourceBackedExpression(binaryOperator.right()))
            || (containsAbsent(binaryOperator.right()) && hasSourceBackedExpression(binaryOperator.left()));
    }

    private static boolean containsAbsent(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof AbsentFunction);
    }

    /**
     * Whether a match pairs or copies series by the metric name: {@code on (...)}, {@code group_left (...)} or
     * {@code group_right (...)} listing {@code __name__}. {@code ignoring (__name__)} only drops it from the signature.
     * A label may be written by its path below one of the {@code roots}, as the translation reads it.
     */
    private static boolean matchesOnMetricName(VectorMatch match, List<String> roots) {
        Predicate<String> metricName = label -> LabelMatcher.NAME.equals(AbstractTimeSeriesMetadataFunction.labelName(label, roots));
        return (match.filter() == VectorMatch.Filter.ON && match.filterLabels().stream().anyMatch(metricName))
            || match.groupingLabels().stream().anyMatch(metricName);
    }

    private static boolean containsVectorMatch(LogicalPlan plan) {
        return plan.anyMatch(
            p -> p instanceof VectorBinaryOperator op && (p instanceof VectorBinarySet) == false && op.match() != VectorMatch.NONE
        );
    }

    /**
     * The limit the operands of a binary operator whose both sides read source data run into, as a message pattern taking
     * the operator's source text, or null where there is none.
     * <p>
     * An arithmetic or comparison operator without {@code on}/{@code ignoring} is fused: both operands are computed in one
     * shared aggregation, which only works for operands aggregated alike - both per series, or both one level across series,
     * where {@code topk}/{@code bottomk}/{@code limitk}/{@code limit_ratio} and {@code scalar()} count as a level too. Any other
     * operator computes each operand on its own; there, only a {@code sum}-like aggregate nested inside another is unsupported.
     */
    private static String sourceBackedLimit(VectorBinaryOperator binaryOperator) {
        LogicalPlan left = binaryOperator.left();
        LogicalPlan right = binaryOperator.right();
        boolean fused = binaryOperator instanceof VectorBinarySet == false && binaryOperator.match() == VectorMatch.NONE;
        Predicate<LogicalPlan> isAggregation = fused ? PromqlCommand::isAcrossSeries : AcrossSeriesAggregate.class::isInstance;
        if (fused && (scalarOfVector(left) && hasLabels(right) || scalarOfVector(right) && hasLabels(left))) {
            return "binary operations between scalar() of a vector and a vector with labels are not supported at this time [{}]";
        } else if (usesNestedAggregation(left, isAggregation) || usesNestedAggregation(right, isAggregation)) {
            // TODO: Support nested aggregations in binary operator operands.
            // https://github.com/elastic/elasticsearch/issues/158183
            return "binary expressions with nested aggregations are not supported at this time [{}]";
        } else if (fused && (usesReduction(left) || usesReduction(right))) {
            return "binary operations over topk, bottomk, limitk or limit_ratio are not supported at this time [{}]";
        } else if (fused && aggregatesAcrossSeries(left) != aggregatesAcrossSeries(right)) {
            return "binary operations between an aggregated and a raw vector are not supported at this time [{}]";
        }
        return null;
    }

    /**
     * Whether an arithmetic or comparison operator without vector matching computes both operands in one shared aggregate
     * where every node predates the time series metadata functions, that is, where the verifier accepts it without them.
     * With them every other such operator joins its operands as pipelines of their own: no operands fold into one aggregate
     * that would not without them.
     */
    public static boolean sharesAggregate(VectorBinaryOperator binaryOperator) {
        LogicalPlan left = binaryOperator.left();
        LogicalPlan right = binaryOperator.right();
        if (usesWithoutGrouping(left) || usesWithoutGrouping(right)) {
            return false;
        }
        // Beside a scalar reading no source an operand stays one pipeline, which nothing below changes.
        if (isConstantScalar(left) == false && isConstantScalar(right) == false) {
            // Without them a comparison compares a vector with a literal, and only at the top level.
            if (binaryOperator.anyMatch(VectorBinaryComparison.class::isInstance)) {
                return false;
            }
            // A relabel changes the labels of one operand's series only, which one aggregate computing both does not carry.
            if (left.anyMatch(MetadataManipulationFunction.class::isInstance)
                || right.anyMatch(MetadataManipulationFunction.class::isInstance)) {
                return false;
            }
        }
        if (hasSourceBackedExpression(left) && hasSourceBackedExpression(right)) {
            return sourceBackedLimit(binaryOperator) == null && collectAllOffsetsForBranch(binaryOperator).size() <= 1;
        }
        return pairsCountValuesWithRawOperand(left, right) == false && pairsCountValuesWithRawOperand(right, left) == false;
    }

    /** Whether both operands read metrics and not the same ones. */
    public static boolean readsDifferentMetrics(VectorBinaryOperator op) {
        Set<String> left = metricNames(op.left());
        Set<String> right = metricNames(op.right());
        return left.isEmpty() == false && right.isEmpty() == false && left.equals(right) == false;
    }

    private static boolean usesReduction(LogicalPlan plan) {
        return plan.anyMatch(AcrossSeriesReduction.class::isInstance);
    }

    private static boolean aggregatesAcrossSeries(LogicalPlan plan) {
        return plan.anyMatch(PromqlCommand::isAcrossSeries);
    }

    private static boolean isAcrossSeries(LogicalPlan plan) {
        return plan instanceof AcrossSeriesAggregate || plan instanceof AcrossSeriesReduction || plan instanceof ScalarConversionFunction;
    }

    /** A scalar computed from a vector: {@code scalar(...)} of source-backed data, possibly inside scalar arithmetic. */
    private static boolean scalarOfVector(LogicalPlan plan) {
        return PromqlPlan.returnsScalar(plan)
            && plan.anyMatch(p -> p instanceof ScalarConversionFunction scalar && hasSourceBackedExpression(scalar.child()));
    }

    /** Whether a vector's series carry labels: named label columns or a {@code _timeseries}. */
    private static boolean hasLabels(LogicalPlan plan) {
        return PromqlPlan.returnsScalar(plan) == false && plan.output().isEmpty() == false;
    }

    /** Whether a node matching {@code isAggregation} sits under another one. */
    private static boolean usesNestedAggregation(LogicalPlan plan, Predicate<LogicalPlan> isAggregation) {
        return plan.anyMatch(p -> isAggregation.test(p) && p instanceof UnaryPlan unary && unary.child().anyMatch(isAggregation));
    }

    private static boolean usesWithoutGrouping(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof AcrossSeriesAggregate agg && agg.grouping() == AcrossSeriesAggregate.Grouping.WITHOUT);
    }

    private static boolean hasConcreteLabels(LogicalPlan plan) {
        return plan.output().stream().noneMatch(attribute -> MetadataAttribute.isTimeSeriesAttributeName(attribute.name()));
    }

    /**
     * Whether the time series metadata of {@code operand} may hold {@code label} that no column of its output lists: a node of the
     * operand names it, as a relabel writing it does, and the operand keeps its labels packed, where a {@code without(...)}
     * aggregation above that node carries the label on without naming it.
     */
    public static boolean mayPackLabel(LogicalPlan operand, String label) {
        return hasConcreteLabels(operand) == false && operand.anyMatch(node -> namesLabel(node, label));
    }

    /**
     * Whether {@code node} names {@code label} among the labels of its result. An aggregate grouping {@code by (__name__)}
     * does whether or not the source maps the label: where the metric is a field the grouping reads no name and leaves it out
     * of its output, while Prometheus groups by the name every series has.
     */
    private static boolean namesLabel(LogicalPlan node, String label) {
        List<Attribute> labels = new ArrayList<>(node.output());
        if (node instanceof AcrossSeriesAggregate aggregate && aggregate.grouping() == AcrossSeriesAggregate.Grouping.BY) {
            labels.addAll(aggregate.groupings());
        }
        if (node instanceof CountValuesAggregate countValues) {
            labels.add(countValues.valueLabel());
        }
        return labels.stream().anyMatch(attribute -> label.equals(PromqlLabels.labelName(attribute)));
    }

    /**
     * Whether an opaque operand pairs different metrics on a source mapping {@code __name__} as a dimension, as Prometheus
     * remote write does. Every metric then has series of its own, so folding both into one shared frame yields no rows.
     */
    private boolean pairsMetricsInSeparateSeries(VectorBinaryOperator op) {
        if (hasConcreteLabels(op.left()) && hasConcreteLabels(op.right())) {
            return false;
        }
        return readsDifferentMetrics(op) && storesMetricName();
    }

    /**
     * Whether the {@code or} chain at the top of the query flattens into one union that keeps one series per label set. With
     * the time series metadata functions the union matches without the metric name, as Prometheus' or does, so a chain with an
     * operand outputting {@code __name__}, as {@code by (__name__)} or {@code count_values("__name__", ...)} does, is not
     * flattened: such an operand may hold several series of one label set, all of which Prometheus keeps. Each {@code or} of
     * the chain then matches on its own, like one below the top level.
     */
    public boolean flattensUnion(boolean enableTsMetaFunctions) {
        return enableTsMetaFunctions == false
            || promqlPlan().output().stream().noneMatch(label -> LabelMatcher.NAME.equals(PromqlLabels.labelName(label)));
    }

    /** Whether the source stores the metric name as a {@code __name__} dimension, as Prometheus remote write does. */
    public boolean storesMetricName() {
        return child().output()
            .stream()
            .anyMatch(a -> a instanceof FieldAttribute f && f.isDimension() && LabelMatcher.NAME.equals(PromqlLabels.labelName(f)));
    }

    /** Whether a dimension the source stores below one of {@code roots}, as {@code attributes.cpu}, is the label {@code label}. */
    private boolean storesLabel(String label, List<String> roots) {
        return child().output()
            .stream()
            .anyMatch(
                a -> a instanceof FieldAttribute f
                    && f.isDimension()
                    && label.equals(AbstractTimeSeriesMetadataFunction.labelName(f.fieldName().string(), roots))
            );
    }

    /** Whether the source stores a label named {@code label} as a dimension. */
    public boolean storesLabel(String label) {
        return child().output()
            .stream()
            .anyMatch(a -> a instanceof FieldAttribute f && f.isDimension() && label.equals(PromqlLabels.labelName(f)));
    }

    private static Set<String> metricNames(LogicalPlan plan) {
        Set<String> names = new HashSet<>();
        for (Selector selector : plan.collect(Selector.class)) {
            if (selector instanceof LiteralSelector == false && selector.series() instanceof Attribute series) {
                names.add(series.name());
            }
        }
        return names;
    }

    /**
     * Collects the distinct signed offsets of the source-backed selectors under {@code plan}. Literal selectors
     * carry no data window and are excluded. More than one distinct value within a merged binary operator is
     * unsupported (see the verifier guard).
     */
    public static Set<Duration> collectAllOffsetsForBranch(LogicalPlan plan) {
        Set<Duration> offsets = new HashSet<>();
        for (Selector selector : plan.collect(Selector.class)) {
            if (selector instanceof LiteralSelector == false && selector.evaluation() != null) {
                offsets.add(selector.evaluation().offsetDuration());
            }
        }
        return offsets;
    }

    /**
     * The signed offset shared by the source-backed selectors in {@code branch}, as a constant time shift to add to
     * {@code @timestamp}. The verifier guarantees a merged branch is offset-uniform (heterogeneous offsets in a binary
     * expression are rejected), so the first source-backed selector's offset is representative. {@link Duration#ZERO}
     * when there is none.
     */
    public Duration collectFirstOffsetForBranch(LogicalPlan branch) {
        for (Selector selector : branch.collect(Selector.class)) {
            if (selector instanceof LiteralSelector == false && selector.evaluation() != null) {
                return selector.evaluation().offsetDuration();
            }
        }
        return Duration.ZERO;
    }

    /**
     * Returns the source-side timestamp lookback window.
     * Explicit and implicit range selectors contribute their requested window.
     * Instant queries extend that window to at least the Prometheus lookback delta.
     */
    public Duration sourceFilterWindow() {
        return sourceFilterWindow(promqlPlan());
    }

    /** Returns the source-side timestamp lookback window of one {@code branch}, see {@link #sourceFilterWindow()}. */
    public Duration sourceFilterWindow(LogicalPlan branch) {
        Duration window = maxRangeSelectorWindow(branch);
        if (isInstantQuery() && DEFAULT_LOOKBACK.compareTo(window) > 0) {
            window = DEFAULT_LOOKBACK;
        }
        return window;
    }

    /**
     * Returns the local evaluation timestamp for the current selector branch.
     * <p>
     * Unlike {@link PromqlCommand#timestamp()}, which returns the global evaluation timestamp,
     * this function returns the plan branch timestamp and includes any applied offset.
     */
    public Expression collectEvaluationTimestampForBranch(LogicalPlan branch) {
        var offset = collectFirstOffsetForBranch(branch);
        var timestamp = timestamp();
        if (timestamp == null || timestamp.resolved() == false) {
            return timestamp;
        }
        boolean normalizeToMillis = timestamp.dataType() == DataType.DATE_NANOS;
        if (offset.isZero() && normalizeToMillis == false) {
            return timestamp;
        }
        // TODO: use unique names?
        DataType type = normalizeToMillis ? DataType.DATETIME : timestamp.dataType();
        return new ReferenceAttribute(source(), null, TIMESTAMP_COLUMN, type);
    }

    /**
     * Returns the TSTEP bucket step for instant queries: the max range-selector window,
     * falling back to {@link #DEFAULT_LOOKBACK} only when no range selectors are present.
     * Unlike {@link #sourceFilterWindow()}, this does not floor explicit windows up to
     * DEFAULT_LOOKBACK.
     */
    public Duration resolveInstantQueryWindow() {
        return resolveInstantQueryWindow(promqlPlan());
    }

    /** Returns the TSTEP bucket step of one {@code branch} of an instant query, see {@link #resolveInstantQueryWindow()}. */
    public Duration resolveInstantQueryWindow(LogicalPlan branch) {
        Duration window = maxRangeSelectorWindow(branch);
        return window.isZero() ? DEFAULT_LOOKBACK : window;
    }

    /**
     * Resolves the implicit range placeholder to a concrete duration based on step and scrape interval.
     * The implicit window is calculated as {@code max(step, scrape_interval)}.
     */
    public Literal resolveImplicitRangeWindow() {
        Duration step = foldDuration(resolveTimeBucketSize(), STEP);
        Duration scrapeInterval = foldDuration(scrapeInterval(), SCRAPE_INTERVAL);
        return Literal.timeDuration(source(), step.compareTo(scrapeInterval) >= 0 ? step : scrapeInterval);
    }

    /**
     * The window a range selector reads: its explicit range, or the {@link #resolveImplicitRangeWindow() implicit window}
     * when the range is the placeholder an instant vector gets where a range vector is expected.
     */
    public Expression resolveRangeWindow(Expression range) {
        return isImplicitRangePlaceholder(range) ? resolveImplicitRangeWindow() : range;
    }

    public Expression resolveTimeBucketSize() {
        if (isRangeQuery()) {
            return Literal.timeDuration(source(), PromqlLogicalPlanBuilder.foldStep(timestamp(), start(), end(), step(), buckets()));
        }
        return Literal.timeDuration(source(), DEFAULT_LOOKBACK);
    }

    private Duration maxRangeSelectorWindow(LogicalPlan plan) {
        Duration window = Duration.ZERO;
        for (var selector : plan.collect(RangeSelector.class)) {
            var r = selector.range();
            Duration local;
            if (isImplicitRangePlaceholder(r)) {
                local = foldDuration(resolveImplicitRangeWindow(), RANGE);
            } else if (r.foldable()) {
                local = foldDuration(r, RANGE);
            } else {
                continue;
            }
            if (local.compareTo(window) > 0) {
                window = local;
            }
        }
        return window;
    }

    private static boolean isImplicitRangePlaceholder(Expression range) {
        return range.foldable()
            && range.fold(FoldContext.small()) instanceof Duration duration
            && duration.equals(PromqlLogicalPlanBuilder.IMPLICIT_RANGE_PLACEHOLDER);
    }

    private static Duration foldDuration(Expression expression, String paramName) {
        if (expression != null && expression.foldable() && expression.fold(FoldContext.small()) instanceof Duration duration) {
            return duration;
        }
        throw new QlIllegalArgumentException("Expected [{}] to be a duration literal, got [{}]", paramName, expression);
    }
}
