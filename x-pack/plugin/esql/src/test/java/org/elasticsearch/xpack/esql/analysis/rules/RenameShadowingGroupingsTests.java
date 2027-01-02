/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.First;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Last;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Latest;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;

import java.time.Period;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * A grouping named like a column that the aggregations or the other groupings read, such as {@code @timestamp} for
 * {@code LATEST}, must not take that column away from them when the optimizer moves the grouping into an {@link Eval}.
 * Before {@link RenameShadowingGroupings}, such queries failed with "optimized incorrectly due to missing references".
 */
public class RenameShadowingGroupingsTests extends AbstractLogicalPlanOptimizerTests {

    public RenameShadowingGroupingsTests(VersionMode versionMode) {
        super(versionMode);
    }

    /**
     * The analyzer renames the grouping and names it {@code @timestamp} again in a projection.
     * {@snippet lang="text":
     * Limit[1000[INTEGER],false,false]
     * \_Project[[v{r}#5, $$@timestamp$temp_name$12{r$}#13 AS @timestamp#8]]
     *   \_Aggregate[[BUCKET(@timestamp{f}#9,PT1H[TIME_DURATION]) AS $$@timestamp$temp_name$12#13],
     *     [latest(message{f}#11, @timestamp{f}#9) AS v#5, $$@timestamp$temp_name$12{r$}#13]]
     *     \_EsRelation[sample_data][@timestamp{f}#9, client_ip{f}#10, ..]
     * }
     */
    public void testAnalyzerRenamesGrouping() {
        var plan = sampleDataAnalyzer().query("FROM sample_data | STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour)");

        assertThat(Expressions.names(plan.output()), contains("v", "@timestamp"));
        var project = as(as(plan, Limit.class).child(), Project.class);
        var output = as(project.projections().getLast(), Alias.class);
        assertThat(output.name(), equalTo("@timestamp"));
        var aggregate = as(project.child(), Aggregate.class);
        var bucket = as(aggregate.groupings().getFirst(), Alias.class);
        assertThat(bucket.name(), startsWith("$$@timestamp"));
        assertThat(as(output.child(), ReferenceAttribute.class).id(), equalTo(bucket.id()));
        var latest = as(Alias.unwrap(aggregate.aggregates().getFirst()), Latest.class);
        var relation = as(aggregate.child(), EsRelation.class);
        assertThat(latest.references(), hasItem(timestampField(relation)));
    }

    /**
     * An {@code INLINE STATS} keeps a copy of each aliased grouping in its aggregates. Renaming a shadowing grouping keeps
     * that copy as the renamed {@link Alias} rather than replacing it with a {@link ReferenceAttribute}.
     */
    public void testAnalyzerKeepsRenamedGroupingCopyInInlineStats() {
        String query = "FROM sample_data | INLINE STATS c = COUNT() BY message = client_ip, length = LENGTH(message)";
        var analyzed = sampleDataAnalyzer().query(query);

        var project = as(as(analyzed, Limit.class).child(), Project.class);
        var inlineStats = as(project.child(), InlineStats.class);
        var aggregate = inlineStats.aggregate();
        var renamedGrouping = as(aggregate.groupings().getFirst(), Alias.class);
        assertThat(renamedGrouping.name(), startsWith("$$message"));
        assertThat(aggregate.aggregates().get(1), equalTo(renamedGrouping));

        var optimized = planSample(query);
        assertThat(Expressions.names(optimized.output()), contains("@timestamp", "client_ip", "event_duration", "c", "message", "length"));
        assertThat(optimized.output().get(4).dataType(), equalTo(DataType.IP));
        assertThat(optimized.output().get(5).dataType(), equalTo(DataType.INTEGER));
    }

    /**
     * A {@code STATS} without aggregations whose first grouping shadows a column that a second grouping aliases still reads
     * the input column in the second grouping.
     */
    public void testStatsWithoutAggregatesShadowingColumnOfOtherGrouping() {
        var plan = planSample("FROM sample_data | STATS BY event_duration = event_duration + 1, d = event_duration");

        assertThat(Expressions.names(plan.output()), contains("event_duration", "d"));
        var aggregates = plan.collect(Aggregate.class);
        assertThat(aggregates, hasSize(1));
        var aggregate = aggregates.getFirst();
        var relations = plan.collect(EsRelation.class);
        assertThat(relations, hasSize(1));
        Attribute durationField = relations.getFirst()
            .output()
            .stream()
            .filter(a -> a.name().equals("event_duration"))
            .findFirst()
            .orElseThrow();
        assertThat(aggregate.groupings(), hasItem(durationField));
        var d = as(aggregate.aggregates().getLast(), Alias.class);
        assertThat(d.name(), equalTo("d"));
        assertThat(as(d.child(), Attribute.class).id(), equalTo(durationField.id()));
    }

    /**
     * {@code FORK} branches with {@code INLINE STATS} that change a column's type while aliasing the original column optimize
     * and keep both column types in the merged output.
     */
    public void testForkBranchesWithInlineStatsShadowingAndAliasOfShadowedColumn() {
        String inlineStats = "INLINE STATS c = COUNT(*) BY message = LENGTH(message), original = message";
        var plan = planSample("FROM sample_data | FORK (WHERE event_duration > 2000000 | " + inlineStats + ") (" + inlineStats + ")");

        Map<String, DataType> outputTypes = new TreeMap<>();
        for (Attribute attribute : plan.output()) {
            outputTypes.put(attribute.name(), attribute.dataType());
        }
        assertThat(outputTypes.get("message"), equalTo(DataType.INTEGER));
        assertThat(outputTypes.get("original"), equalTo(DataType.KEYWORD));
    }

    /**
     * {@snippet lang="text":
     * Limit[1000[INTEGER],false,false]
     * \_Aggregate[[$$@timestamp$temp_name$28{r$}#29],[LAST(message{f}#26,@timestamp{f}#23,true[BOOLEAN],PT0S[TIME_DURATION])
     *   AS v#21, $$@timestamp$temp_name$28{r$}#29 AS @timestamp#18]]
     *   \_Eval[[BUCKET(@timestamp{f}#23,PT1H[TIME_DURATION]) AS $$@timestamp$temp_name$28#29]]
     *     \_EsRelation[sample_data][@timestamp{f}#23, client_ip{f}#24, ..]
     * }
     */
    public void testStatsByBucketNamedTimestamp() {
        var plan = planSample("FROM sample_data | STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour)");

        assertThat(Expressions.names(plan.output()), contains("v", "@timestamp"));
        var limit = as(plan, Limit.class);
        var aggregate = as(limit.child(), Aggregate.class);
        assertThat(aggregate.groupings(), hasSize(1));
        var bucket = as(aggregate.groupings().getFirst(), ReferenceAttribute.class);
        assertThat(bucket.name(), startsWith("$$@timestamp"));
        assertThat(aggregate.aggregates(), hasSize(2));
        var last = as(Alias.unwrap(aggregate.aggregates().get(0)), Last.class);
        var output = as(aggregate.aggregates().get(1), Alias.class);
        assertThat(output.name(), equalTo("@timestamp"));
        assertThat(as(output.child(), ReferenceAttribute.class).id(), equalTo(bucket.id()));

        var eval = as(aggregate.child(), Eval.class);
        assertThat(eval.fields(), hasSize(1));
        assertThat(eval.fields().getFirst().id(), equalTo(bucket.id()));
        as(eval.fields().getFirst().child(), Bucket.class);
        var relation = as(eval.child(), EsRelation.class);
        assertThat(as(last.sort(), Attribute.class).id(), equalTo(timestampField(relation).id()));
    }

    /**
     * The left side of the join outputs both the {@code @timestamp} field, which the aggregation reads, and the renamed
     * bucket, which is the join key. The projection on top drops the field and names the bucket {@code @timestamp}.
     * {@snippet lang="text":
     * Project[[client_ip{f}#11, event_duration{f}#12, message{f}#13, v{r}#5, $$@timestamp$temp_name$15{r$}#16 AS @timestamp#8]]
     * \_Limit[1000[INTEGER],false,false]
     *   \_InlineJoin[LEFT,[$$@timestamp$temp_name$15{r$}#16],[$$@timestamp$temp_name$15{r$}#16]]
     *     |_Eval[[BUCKET(@timestamp{f}#10,PT1H[TIME_DURATION]) AS $$@timestamp$temp_name$15#16]]
     *     | \_EsRelation[sample_data][@timestamp{f}#10, client_ip{f}#11, event_duration..]
     *     \_Aggregate[[$$@timestamp$temp_name$15{r$}#16],[LAST(message{f}#13,@timestamp{f}#10,true[BOOLEAN],PT0S[TIME_DURATION])
     *       AS v#5, $$@timestamp$temp_name$15{r$}#16]]
     *       \_StubRelation[[@timestamp{f}#10, client_ip{f}#11, event_duration{f}#12, message{f}#13, $$@timestamp$temp_name$15{r$}#16]]
     * }
     */
    public void testInlineStatsByBucketNamedTimestamp() {
        var plan = planSample("FROM sample_data | INLINE STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour)");

        var project = as(plan, Project.class);
        assertThat(Expressions.names(project.projections()), contains("client_ip", "event_duration", "message", "v", "@timestamp"));
        var output = as(project.projections().getLast(), Alias.class);
        var bucket = as(output.child(), ReferenceAttribute.class);
        assertThat(bucket.name(), startsWith("$$@timestamp"));

        var limit = as(project.child(), Limit.class);
        var join = as(limit.child(), InlineJoin.class);
        assertThat(join.config().leftFields(), hasSize(1));
        assertThat(join.config().leftFields().getFirst().id(), equalTo(bucket.id()));
        var eval = as(join.left(), Eval.class);
        assertThat(eval.fields(), hasSize(1));
        assertThat(eval.fields().getFirst().id(), equalTo(bucket.id()));
        var relation = as(eval.child(), EsRelation.class);
        Attribute timestamp = timestampField(relation);

        var aggregate = as(join.right(), Aggregate.class);
        assertThat(aggregate.groupings(), hasSize(1));
        assertThat(as(aggregate.groupings().getFirst(), ReferenceAttribute.class).id(), equalTo(bucket.id()));
        var last = as(Alias.unwrap(aggregate.aggregates().getFirst()), Last.class);
        assertThat(as(last.sort(), Attribute.class).id(), equalTo(timestamp.id()));
        var stub = as(aggregate.child(), StubRelation.class);
        assertThat(stub.output(), hasItem(timestamp));
    }

    /**
     * Whatever the grouping named {@code @timestamp} is, the implicit {@code @timestamp} of {@code EARLIEST} and
     * {@code LATEST} still reads the {@code @timestamp} field after optimization.
     */
    public void testImplicitTimestampReadsTimestampFieldAfterOptimization() {
        List<String> queries = List.of(
            "FROM sample_data | STATS v = EARLIEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour)",
            "FROM sample_data | STATS v = LATEST(message) BY @timestamp = DATE_TRUNC(1 hour, @timestamp)",
            "FROM sample_data | STATS v = LATEST(message) BY @timestamp = client_ip",
            "FROM sample_data | STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour), client_ip",
            "FROM sample_data | STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour), d = BUCKET(@timestamp, 1 day)",
            "FROM sample_data | STATS v = LATEST(event_duration) + 1 BY @timestamp = BUCKET(@timestamp, 1 hour)",
            "FROM sample_data | STATS v = LATEST(message) WHERE event_duration > 0 BY @timestamp = BUCKET(@timestamp, 1 hour)",
            "FROM sample_data | STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour) | SORT @timestamp",
            "FROM sample_data | STATS v = LATEST(message) BY @timestamp = CATEGORIZE(message)",
            "FROM sample_data | INLINE STATS v = EARLIEST(message) BY @timestamp = DATE_TRUNC(1 hour, @timestamp)",
            "FROM sample_data | INLINE STATS v = LATEST(message) BY @timestamp = client_ip",
            "FROM sample_data | INLINE STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour) | KEEP v, @timestamp",
            "FROM sample_data | INLINE STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour) | WHERE @timestamp > \"2023\"",
            "FROM sample_data | SORT event_duration | INLINE STATS v = LATEST(message) BY @timestamp = client_ip"
        );

        Map<String, String> problemsByQuery = new TreeMap<>();
        for (String query : queries) {
            String problem = implicitTimestampProblem(query);
            if (problem != null) {
                problemsByQuery.put(query, problem);
            }
        }
        assertThat(problemsByQuery, equalTo(Map.of()));
    }

    /**
     * An explicit {@code @timestamp} in the aggregations reads the grouping of that name, as without the rename.
     */
    public void testExplicitTimestampReadsRenamedGrouping() {
        var plan = planSample(
            "FROM sample_data | STATS v = LATEST(message), m = MAX(@timestamp) BY @timestamp = BUCKET(@timestamp, 1 hour)"
        );

        assertThat(Expressions.names(plan.output()), contains("v", "m", "@timestamp"));
        var aggregate = as(as(plan, Limit.class).child(), Aggregate.class);
        var bucket = as(aggregate.groupings().getFirst(), ReferenceAttribute.class);
        var max = as(Alias.unwrap(aggregate.aggregates().get(1)), Max.class);
        assertThat(as(max.field(), ReferenceAttribute.class).id(), equalTo(bucket.id()));
        var last = as(Alias.unwrap(aggregate.aggregates().get(0)), Last.class);
        var relation = as(as(aggregate.child(), Eval.class).child(), EsRelation.class);
        assertThat(as(last.sort(), Attribute.class).id(), equalTo(timestampField(relation).id()));
    }

    /**
     * A grouping that only renames a column stays in the aggregation above the {@link Eval}, so the bucket named
     * {@code @timestamp} would hide the field from {@code t}.
     * {@snippet lang="text":
     * Limit[1000[INTEGER],false,false]
     * \_Aggregate[[$$@timestamp$temp_name$33{r$}#34, @timestamp{f}#29],[COUNT(*[KEYWORD],true[BOOLEAN],PT0S[TIME_DURATION])
     *   AS c#26, $$@timestamp$temp_name$33{r$}#34 AS @timestamp#21, @timestamp{f}#29 AS t#24]]
     *   \_Eval[[BUCKET(@timestamp{f}#29,PT1H[TIME_DURATION]) AS $$@timestamp$temp_name$33#34]]
     *     \_EsRelation[sample_data][@timestamp{f}#29, client_ip{f}#30, ..]
     * }
     */
    public void testStatsByBucketNamedTimestampAndTimestamp() {
        var plan = planSample("FROM sample_data | STATS c = COUNT() BY @timestamp = BUCKET(@timestamp, 1 hour), t = @timestamp");

        assertThat(Expressions.names(plan.output()), contains("c", "@timestamp", "t"));
        var aggregate = as(as(plan, Limit.class).child(), Aggregate.class);
        var relation = as(as(aggregate.child(), Eval.class).child(), EsRelation.class);
        Attribute timestamp = timestampField(relation);
        assertThat(aggregate.groupings(), hasItem(timestamp));
        var t = as(aggregate.aggregates().getLast(), Alias.class);
        assertThat(t.name(), equalTo("t"));
        assertThat(as(t.child(), Attribute.class).id(), equalTo(timestamp.id()));
    }

    /**
     * The left side of the join computes both groupings, and {@code t} reads the {@code @timestamp} field there.
     * {@snippet lang="text":
     * Project[[client_ip{f}#58, event_duration{f}#59, message{f}#60, c{r}#50, $$@timestamp$temp_name$61{r$}#62 AS @timestamp#53,
     *   t{r}#56]]
     * \_Limit[1000[INTEGER],false,false]
     *   \_InlineJoin[LEFT,[$$@timestamp$temp_name$61{r$}#62, t{r}#56],[$$@timestamp$temp_name$61{r$}#62, t{r}#56]]
     *     |_Project[[@timestamp{f}#57, client_ip{f}#58, event_duration{f}#59, message{f}#60, $$@timestamp$temp_name$61{r$}#62,
     *     |   @timestamp{f}#57 AS t#56]]
     *     | \_Eval[[BUCKET(@timestamp{f}#57,PT1H[TIME_DURATION]) AS $$@timestamp$temp_name$61#62]]
     *     |   \_EsRelation[sample_data][@timestamp{f}#57, client_ip{f}#58, ..]
     *     \_Aggregate[[$$@timestamp$temp_name$61{r$}#62, t{r}#56],[COUNT(*[KEYWORD],true[BOOLEAN],PT0S[TIME_DURATION]) AS c#50,
     *       $$@timestamp$temp_name$61{r$}#62, t{r}#56]]
     *       \_StubRelation[[@timestamp{f}#57, client_ip{f}#58, event_duration{f}#59, message{f}#60, ..]]
     * }
     */
    public void testInlineStatsByBucketNamedTimestampAndTimestamp() {
        var plan = planSample("FROM sample_data | INLINE STATS c = COUNT() BY @timestamp = BUCKET(@timestamp, 1 hour), t = @timestamp");

        var project = as(plan, Project.class);
        assertThat(Expressions.names(project.projections()), contains("client_ip", "event_duration", "message", "c", "@timestamp", "t"));
        var join = as(as(project.child(), Limit.class).child(), InlineJoin.class);
        assertThat(Expressions.names(join.config().leftFields()), contains(startsWith("$$@timestamp"), equalTo("t")));
        var left = as(join.left(), Project.class);
        var t = as(left.projections().getLast(), Alias.class);
        assertThat(t.name(), equalTo("t"));
        var relation = as(as(left.child(), Eval.class).child(), EsRelation.class);
        assertThat(as(t.child(), Attribute.class).id(), equalTo(timestampField(relation).id()));
    }

    /**
     * The analyzer renames a grouping named like a column that another grouping reads, and the output keeps the names of the
     * query. A computed grouping like {@code LENGTH(message)} would see the column without the rename, as it lands in the same
     * {@link Eval} as the shadowing grouping. The analyzer renames for it anyway.
     */
    public void testGroupingShadowingColumnOfOtherGroupingIsRenamed() {
        List<String> queries = List.of(
            "FROM sample_data | STATS c = COUNT() BY message = client_ip, m = message",
            "FROM sample_data | STATS c = COUNT() BY message = TO_UPPER(message), length = LENGTH(message)",
            "FROM sample_data | STATS c = COUNT() BY message = TO_UPPER(message), m = message",
            "FROM sample_data | INLINE STATS c = COUNT() BY message = client_ip, m = message",
            "FROM sample_data | INLINE STATS c = COUNT() BY message = TO_STRING(client_ip), length = LENGTH(message)"
        );
        for (String query : queries) {
            LogicalPlan analyzed = sampleDataAnalyzer().query(query);
            List<String> groupingNames = new ArrayList<>();
            analyzed.forEachDown(Aggregate.class, aggregate -> groupingNames.addAll(Expressions.names(aggregate.groupings())));
            assertThat(query, groupingNames, hasItem(startsWith("$$message")));
            List<String> outputNames = Expressions.names(analyzed.output());
            assertThat(query, outputNames, hasItem("message"));
            assertThat(query, Expressions.names(planSample(query).output()), equalTo(outputNames));
        }
    }

    /**
     * The analyzer keeps the name of a grouping that shadows no column the rest of the command reads. The grouping itself
     * can read the column, as it computes its value before it hides the column.
     */
    public void testGroupingShadowingNoReadColumnKeepsItsName() {
        List<String> queries = List.of(
            "FROM sample_data | STATS v = MAX(event_duration) BY @timestamp = BUCKET(@timestamp, 1 hour)",
            "FROM sample_data | STATS v = LATEST(message) BY bucket = BUCKET(@timestamp, 1 hour)",
            "FROM sample_data | STATS v = LATEST(message) BY @timestamp",
            "FROM sample_data | STATS v = COUNT(*) BY message = TO_UPPER(message)",
            "FROM sample_data | STATS v = COUNT(*) BY message = TO_UPPER(message), ip = client_ip",
            "FROM sample_data | INLINE STATS v = MAX(event_duration) BY @timestamp = BUCKET(@timestamp, 1 hour)"
        );
        for (String query : queries) {
            LogicalPlan analyzed = sampleDataAnalyzer().query(query);
            List<String> groupingNames = new ArrayList<>();
            analyzed.forEachDown(Aggregate.class, aggregate -> groupingNames.addAll(Expressions.names(aggregate.groupings())));
            assertThat(query, groupingNames, everyItem(not(startsWith("$$"))));
        }
    }

    /**
     * Of two groupings named {@code @timestamp}, the last one wins, as without the rename. The analyzer drops the first one
     * before it renames the second, and reports the override once.
     */
    public void testOverriddenGroupingStaysOverridden() {
        var plan = planSample(
            "FROM sample_data | STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour), "
                + "@timestamp = BUCKET(@timestamp, 1 day)"
        );
        assertWarnings("Line 1:49: Field '@timestamp' shadowed by field at line 1:90");

        assertThat(Expressions.names(plan.output()), contains("v", "@timestamp"));
        var aggregate = as(as(plan, Limit.class).child(), Aggregate.class);
        assertThat(aggregate.groupings(), hasSize(1));
        var eval = as(aggregate.child(), Eval.class);
        assertThat(eval.fields(), hasSize(1));
        var bucket = as(eval.fields().getFirst().child(), Bucket.class);
        assertThat(as(bucket.buckets(), Literal.class).value(), equalTo(Period.ofDays(1)));
    }

    /**
     * {@link RenameShadowingGroupings#shadowingGroupings} finds the grouping the analyzer renames, and the optimizer refuses a
     * plan that still has it.
     */
    public void testOptimizerRefusesShadowingGrouping() {
        String query = "FROM sample_data | STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour)";
        var limit = as(sampleDataAnalyzer().query(query), Limit.class);
        assertThat(RenameShadowingGroupings.shadowingGroupings(limit), empty());

        // Undo the rename, keeping the id of the grouping.
        var aggregate = as(as(limit.child(), Project.class).child(), Aggregate.class);
        var renamed = as(aggregate.groupings().getFirst(), Alias.class);
        var shadowing = new Alias(renamed.source(), "@timestamp", renamed.child(), renamed.id());
        var plan = limit.replaceChild(aggregate.with(List.of(shadowing), aggregate.aggregates()));

        assertThat(
            RenameShadowingGroupings.shadowingGroupings(plan),
            contains("grouping [@timestamp] of [STATS v = LATEST(message) BY @timestamp = BUCKET(@timestamp, 1 hour)]")
        );
        AssertionError e = expectThrows(AssertionError.class, () -> optimize(plan));
        assertThat(e.getMessage(), containsString("the analyzer must rename [grouping [@timestamp] of"));
    }

    /**
     * Describes what is wrong with the implicit timestamps of {@code query} after optimization, or returns {@code null} if
     * nothing is.
     */
    private String implicitTimestampProblem(String query) {
        LogicalPlan plan;
        try {
            plan = planSample(query);
        } catch (Exception e) {
            return "fails optimization: " + e.getMessage();
        }
        List<EsRelation> relations = plan.collect(EsRelation.class);
        if (relations.size() != 1) {
            return "expected one relation but found " + relations.size();
        }
        Attribute timestamp = timestampField(relations.getFirst());
        List<Expression> sorts = new ArrayList<>();
        plan.forEachDown(Aggregate.class, aggregate -> aggregate.forEachExpression(Expression.class, expression -> {
            if (expression instanceof First first) {
                sorts.add(first.sort());
            } else if (expression instanceof Last last) {
                sorts.add(last.sort());
            }
        }));
        if (sorts.isEmpty()) {
            return "has no EARLIEST or LATEST";
        }
        List<Expression> otherSorts = sorts.stream()
            .filter(sort -> (sort instanceof Attribute attribute && attribute.id().equals(timestamp.id())) == false)
            .toList();
        return otherSorts.isEmpty() ? null : "reads " + otherSorts + " instead of " + timestamp;
    }

    private static Attribute timestampField(EsRelation relation) {
        List<Attribute> timestamps = relation.output()
            .stream()
            .filter(attribute -> attribute.name().equals(MetadataAttribute.TIMESTAMP_FIELD))
            .toList();
        assertThat(timestamps, hasSize(1));
        return timestamps.getFirst();
    }
}
