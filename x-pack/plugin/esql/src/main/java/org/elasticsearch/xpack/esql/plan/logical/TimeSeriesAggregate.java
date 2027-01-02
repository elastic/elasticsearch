/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.TypedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.expression.function.TimestampAware;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sparkline;
import org.elasticsearch.xpack.esql.expression.function.aggregate.TimeSeriesAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.WindowFunnel;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * An extension of {@link Aggregate} to perform time-series aggregation per time-series, such as rate or _over_time.
 * The grouping must be `_tsid` and `tbucket` or just `_tsid`.
 */
public class TimeSeriesAggregate extends Aggregate implements TimestampAware {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        LogicalPlan.class,
        "TimeSeriesAggregate",
        TimeSeriesAggregate::new
    );
    private static final TransportVersion TIME_SERIES_AGGREGATE_TIMESTAMP = TransportVersion.fromName("time_series_aggregate_timestamp");
    // Retained for wire-format compatibility with nodes that wrote a separate output bucket for the now-removed GCD
    // sub-bucketing; the time bucket is always the output bucket, so it is written twice for those versions.
    public static final TransportVersion TIME_SERIES_OUTPUT_BUCKET = TransportVersion.fromName("time_series_output_bucket");
    // Retained for wire-format compatibility with nodes that wrote the now-removed `collapsed` flag; collapsing is
    // handled by TimeSeriesCollapse rather than a flag on this node.
    private static final TransportVersion TIME_SERIES_AGGREGATE_COLLAPSED = TransportVersion.fromName("time_series_aggregate_collapsed");
    public static final TransportVersion TIME_SERIES_SINGLE_PASS = TransportVersion.fromName("esql_time_series_single_pass");
    private static final TransportVersion TIME_SERIES_ORIGIN = TransportVersion.fromName("time_series_origin");

    private final Bucket timeBucket;
    private final Expression timestamp;
    private final Origin origin;
    private final boolean singlePass;

    public TimeSeriesAggregate(
        Source source,
        LogicalPlan child,
        List<Expression> groupings,
        List<? extends NamedExpression> aggregates,
        Bucket timeBucket,
        Expression timestamp,
        Origin origin,
        boolean singlePass
    ) {
        super(source, child, groupings, aggregates);
        this.timeBucket = timeBucket;
        this.timestamp = timestamp;
        this.origin = origin;
        this.singlePass = singlePass;
    }

    public enum Origin {
        TS_COMMAND,
        PROMQL_COMMAND
    }

    public TimeSeriesAggregate(StreamInput in) throws IOException {
        super(in);
        this.timeBucket = in.readOptionalWriteable(inp -> (Bucket) Bucket.ENTRY.reader.read(inp));
        if (in.getTransportVersion().supports(TIME_SERIES_AGGREGATE_TIMESTAMP)) {
            this.timestamp = in.readOptionalNamedWriteable(Expression.class);
        } else {
            this.timestamp = null;
        }
        if (in.getTransportVersion().supports(TIME_SERIES_OUTPUT_BUCKET)) {
            in.readOptionalWriteable(inp -> (Bucket) Bucket.ENTRY.reader.read(inp));
        }
        if (in.getTransportVersion().supports(TIME_SERIES_AGGREGATE_COLLAPSED)) {
            in.readBoolean(); // discarded: collapsing is handled by TimeSeriesCollapse
        }
        if (in.getTransportVersion().supports(TIME_SERIES_ORIGIN)) {
            this.origin = in.readEnum(Origin.class);
        } else {
            this.origin = Origin.TS_COMMAND;
        }
        this.singlePass = in.getTransportVersion().supports(TIME_SERIES_SINGLE_PASS) && in.readBoolean();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeOptionalWriteable(timeBucket);
        if (out.getTransportVersion().supports(TIME_SERIES_AGGREGATE_TIMESTAMP)) {
            out.writeOptionalNamedWriteable(timestamp);
        }
        if (out.getTransportVersion().supports(TIME_SERIES_OUTPUT_BUCKET)) {
            out.writeOptionalWriteable(timeBucket);
        }
        if (out.getTransportVersion().supports(TIME_SERIES_AGGREGATE_COLLAPSED)) {
            out.writeBoolean(false);
        }
        if (out.getTransportVersion().supports(TIME_SERIES_ORIGIN)) {
            out.writeEnum(origin);
        }
        if (out.getTransportVersion().supports(TIME_SERIES_SINGLE_PASS)) {
            out.writeBoolean(singlePass);
        }
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<Aggregate> info() {
        return NodeInfo.create(this, TimeSeriesAggregate::new, child(), groupings, aggregates, timeBucket, timestamp, origin, singlePass);
    }

    @Override
    public TimeSeriesAggregate replaceChild(LogicalPlan newChild) {
        return new TimeSeriesAggregate(source(), newChild, groupings, aggregates, timeBucket, timestamp, origin, singlePass);
    }

    @Override
    public TimeSeriesAggregate with(LogicalPlan child, List<Expression> newGroupings, List<? extends NamedExpression> newAggregates) {
        return new TimeSeriesAggregate(source(), child, newGroupings, newAggregates, timeBucket, timestamp, origin, singlePass);
    }

    public LogicalPlan withTimestamp(Expression newTimestamp) {
        if (newTimestamp.equals(timestamp)) {
            return this;
        }
        return new TimeSeriesAggregate(source(), child(), groupings, aggregates, timeBucket, newTimestamp, origin, singlePass);
    }

    public Origin origin() {
        return origin;
    }

    public boolean singlePass() {
        return singlePass;
    }

    public TimeSeriesAggregate withSinglePass() {
        return new TimeSeriesAggregate(source(), child(), groupings, aggregates, timeBucket, timestamp, origin, true);
    }

    @Override
    public List<Object> nodeProperties() {
        List<Object> properties = super.nodeProperties();
        return singlePass ? properties : properties.subList(0, properties.size() - 1);
    }

    @Override
    public boolean expressionsResolved() {
        return super.expressionsResolved() && (timeBucket == null || timeBucket.resolved()) && (timestamp == null || timestamp.resolved());
    }

    @Nullable
    public Bucket timeBucket() {
        return timeBucket;
    }

    /**
     * The {@code _tsid} grouping: a time-series aggregate groups by the time series first, and optionally by the time bucket.
     */
    public Attribute tsid() {
        return groupings().stream()
            .map(Expressions::attribute)
            .filter(attribute -> attribute != null && attribute.dataType() == DataType.TSID_DATA_TYPE)
            .findFirst()
            .orElseThrow(() -> new IllegalStateException("time-series aggregate without _tsid grouping: " + groupings()));
    }

    @Override
    public Expression timestamp() {
        return timestamp;
    }

    @Override
    public int hashCode() {
        return Objects.hash(groupings, aggregates, child(), timeBucket, timestamp, origin, singlePass);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        TimeSeriesAggregate other = (TimeSeriesAggregate) obj;
        return Objects.equals(groupings, other.groupings)
            && Objects.equals(aggregates, other.aggregates)
            && Objects.equals(child(), other.child())
            && Objects.equals(timeBucket, other.timeBucket)
            && Objects.equals(timestamp, other.timestamp)
            && origin == other.origin
            && singlePass == other.singlePass;
    }

    public void verify(Failures failures) {
        checkCommandsBeforeAggregation(child(), failures);
        if (origin != Origin.PROMQL_COMMAND) {
            // We forbid grouping by a metric field itself. Metric fields are allowed only inside aggregate functions.
            groupings().forEach(g -> {
                // Histogram buckets are evaluated after the per-series histogram merge, in the second aggregation phase.
                // for unresolved (and hence later nullified) fields we just assume they are histograms, buckets on null types are harmless
                Bucket histogramBucket = Alias.unwrap(g) instanceof Bucket bucket
                    && (bucket.field().resolved() == false || bucket.field().dataType().isHistogram()) ? bucket : null;
                if (histogramBucket != null && histogramBucket.field().resolved()) {
                    verifyHistogramBucket(histogramBucket, failures);
                }
                g.forEachDown(e -> {
                    if (e instanceof FieldAttribute fieldAttr && fieldAttr.isMetric() && histogramBucket == null) {
                        failures.add(
                            fail(
                                fieldAttr,
                                "cannot group by a metric field [{}] in a time-series aggregation. "
                                    + "If you want to group by a metric field, use the FROM "
                                    + "command instead of the TS command.",
                                fieldAttr.sourceText()
                            )
                        );
                    }
                });
            });
        }

        for (NamedExpression aggregate : aggregates) {
            // reject `TS metrics | STATS WINDOW_FUNNEL(...)`, also when nested in an expression
            aggregate.forEachDown(
                WindowFunnel.class,
                funnel -> failures.add(fail(funnel, "window_funnel [{}] can't be used with TS command", funnel.sourceText()))
            );
            if (aggregate instanceof Alias alias && Alias.unwrap(alias) instanceof AggregateFunction outer) {
                if (outer instanceof Count count && count.field().equals(Literal.keyword(source(), StringUtils.WILDCARD))) {
                    // reject `TS metrics | STATS COUNT(*)`
                    failures.add(
                        fail(count, "count_star [{}] can't be used with TS command; use count on a field instead", outer.sourceText())
                    );
                    // reject COUNT(keyword), but allow COUNT(numeric)
                }
                // reject `TS metrics | STATS SPARKLINE(...)`
                if (outer instanceof Sparkline sparkline) {
                    failures.add(fail(sparkline, "sparkline [{}] can't be used with TS command", sparkline.sourceText()));
                }
                outer.fields().forEach(field -> field.forEachDown(AggregateFunction.class, nested -> {
                    if (nested instanceof TimeSeriesAggregateFunction == false) {
                        failures.add(
                            fail(
                                this,
                                "cannot use aggregate function [{}] inside aggregation function [{}];"
                                    + "only time-series aggregation function can be used inside another aggregation function",
                                nested.sourceText(),
                                outer.sourceText()
                            )
                        );
                    }
                    nested.fields()
                        .forEach(
                            field2 -> field2.forEachDown(
                                AggregateFunction.class,
                                nested2 -> failures.add(
                                    fail(
                                        this,
                                        "cannot use aggregate function [{}] inside over-time aggregation function [{}]",
                                        nested2.sourceText(),
                                        nested.sourceText()
                                    )
                                )
                            )
                        );
                }));
            }
        }
    }

    private void verifyHistogramBucket(Bucket bucket, Failures failures) {
        List<AggregateFunction> perSeriesAggregations = new ArrayList<>();
        for (NamedExpression aggregate : aggregates) {
            aggregate.forEachDown(TimeSeriesAggregateFunction.class, function -> {
                if (function.field().semanticEquals(bucket.field())) {
                    perSeriesAggregations.add(function.perTimeSeriesAggregation());
                }
            });
        }
        if (perSeriesAggregations.isEmpty()) {
            failures.add(
                fail(
                    bucket,
                    "histogram field [{}] used in BUCKET must also be aggregated in the same STATS command",
                    bucket.field().sourceText()
                )
            );
            return;
        }
        AggregateFunction expected = perSeriesAggregations.getFirst();
        if (perSeriesAggregations.stream().skip(1).anyMatch(aggregation -> expected.semanticEquals(aggregation) == false)) {
            failures.add(
                fail(bucket, "all uses of histogram field [{}] must have the same per-series aggregation", bucket.field().sourceText())
            );
        }
    }

    @Override
    public void postAnalysisVerification(Failures failures) {
        super.postAnalysisVerification(failures);
        if ((timestamp instanceof TypedAttribute) == false || timestamp.dataType().isDate() == false) {
            if (timestamp instanceof UnresolvedAttribute unresolvedAttr) {
                failures.add(fail(unresolvedAttr, unresolvedAttr.unresolvedMessage()));
            } else {
                failures.add(
                    fail(
                        timestamp,
                        "the TS STATS command requires an @timestamp field of type date or date_nanos but it was of type [{}]",
                        timestamp.dataType().typeName()
                    )
                );
            }
        }
    }

    /**
     * Pre-order walk applying the restrictions on commands between the time-series source and the first aggregation, skipping the
     * right branch of any {@link IndependentSubqueryJoin}: a SORT/LIMIT/etc. inside an IN subquery only shapes the independently executed
     * subquery result, not the time-series source feeding this aggregation.
     * <p>
     * This runs from {@link #verify} before the aggregation is translated, not from {@link #postAnalysisVerification}. The translation
     * adds {@code _tsid} below a {@code FORK} but not to its output, which leaves the {@code FORK} unresolved, and the verifier does not
     * check a plan over unresolved children.
     */
    private void checkCommandsBeforeAggregation(LogicalPlan p, Failures failures) {
        // reject `TS metrics | FORK ... | STATS ...`: the aggregation groups by the _tsid of its source, which a FORK does not carry
        if (p instanceof Fork fork) {
            failures.add(
                fail(
                    fork,
                    "fork [{}] in the time-series before the first aggregation [{}] is not supported",
                    fork.sourceText(),
                    this.sourceText()
                )
            );
            // the branches are not the source of this aggregation, so do not report what they contain
            return;
        }
        // reject `TS metrics | SORT BY ... | STATS ...`
        if (p instanceof OrderBy orderBy) {
            failures.add(
                fail(
                    orderBy,
                    "sorting [{}] between the time-series source and the first aggregation [{}] is not allowed",
                    orderBy.sourceText(),
                    this.sourceText()
                )
            );
        }
        // reject `TS metrics | LIMIT ... | STATS ...`
        if (p instanceof Limit limit) {
            failures.add(
                fail(
                    limit,
                    "limiting [{}] the time-series source before the first aggregation [{}] is not allowed; "
                        + "filter data with a WHERE command instead",
                    limit.sourceText(),
                    this.sourceText()
                )
            );
        }
        // reject `TS metrics | LOOKUP JOIN ... | STATS ...`
        if (p instanceof LookupJoin lookupJoin) {
            failures.add(
                fail(
                    lookupJoin,
                    "lookup join [{}] in the time-series before the first aggregation [{}] is not allowed",
                    lookupJoin.sourceText(),
                    this.sourceText()
                )
            );
        }
        // reject a JOIN on a subquery, e.g., `TS metrics | INNER JOIN (...) ON ... | STATS ...`: the join runs on the coordinator,
        // away from the time series
        if (p instanceof SubqueryJoin subqueryJoin) {
            failures.add(
                fail(
                    subqueryJoin,
                    "JOIN on a subquery [{}] in the time-series before the first aggregation [{}] is not allowed",
                    subqueryJoin.sourceText(),
                    this.sourceText()
                )
            );
        }
        // reject `TS metrics | ENRICH ... | STATS ...`
        if (p instanceof Enrich enrich) {
            failures.add(
                fail(
                    enrich,
                    "enrich [{}] in the time-series before the first aggregation [{}] is not allowed",
                    enrich.sourceText(),
                    this.sourceText()
                )
            );
        }
        // reject `TS metrics | CHANGE POINT ... | STATS ...`
        if (p instanceof ChangePoint changePoint) {
            failures.add(
                fail(
                    changePoint,
                    "change_point [{}] in the time-series the first aggregation [{}] is not allowed",
                    changePoint.sourceText(),
                    this.sourceText()
                )
            );
        }
        // reject `TS metrics | MV_EXPAND ... | STATS ...`
        if (p instanceof MvExpand mvExpand) {
            failures.add(
                fail(
                    mvExpand,
                    "mv_expand [{}] in the time-series before the first aggregation [{}] is not allowed",
                    mvExpand.sourceText(),
                    this.sourceText()
                )
            );
        }
        // reject `TS metrics | NESTED_EXPAND ... | STATS ...`
        if (p instanceof AbstractNestedExpand nestedExpand) {
            failures.add(
                fail(
                    nestedExpand,
                    "nested_expand [{}] in the time-series before the first aggregation [{}] is not allowed",
                    nestedExpand.sourceText(),
                    this.sourceText()
                )
            );
        }
        for (LogicalPlan child : IndependentSubqueryJoin.mainScopeChildren(p)) {
            checkCommandsBeforeAggregation(child, failures);
        }
    }

    @Override
    protected void checkTimeSeriesAggregates(Failures failures) {}
}
