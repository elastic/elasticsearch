/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.SortPreserving;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static java.util.function.Predicate.not;
import static java.util.stream.Stream.concat;
import static org.elasticsearch.xpack.esql.common.Failure.fail;
import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.BYTE;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.COUNTER_DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.COUNTER_INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.COUNTER_LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_PERIOD;
import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.FLATTENED;
import static org.elasticsearch.xpack.esql.core.type.DataType.FLOAT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOHASH;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOHEX;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOTILE;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.HALF_FLOAT;
import static org.elasticsearch.xpack.esql.core.type.DataType.HISTOGRAM;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;
import static org.elasticsearch.xpack.esql.core.type.DataType.OBJECT;
import static org.elasticsearch.xpack.esql.core.type.DataType.SCALED_FLOAT;
import static org.elasticsearch.xpack.esql.core.type.DataType.SHORT;
import static org.elasticsearch.xpack.esql.core.type.DataType.SOURCE;
import static org.elasticsearch.xpack.esql.core.type.DataType.TEXT;
import static org.elasticsearch.xpack.esql.core.type.DataType.TIME_DURATION;
import static org.elasticsearch.xpack.esql.core.type.DataType.TIME_SERIES_METADATA_DATA_TYPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.TSID_DATA_TYPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.elasticsearch.xpack.esql.core.type.DataType.VERSION;
import static org.elasticsearch.xpack.esql.expression.NamedExpressions.mergeOutputAttributes;

/**
 * A hash join whose build (right) side runs first, as a sub-plan, and is then replaced by its result (maps to {@code HashJoinExec}).
 * <p>
 * The {@link Kind} says which command the join runs, and with it the join type and how the build side's keys match.
 * {@link JoinTypes#INNER} drops unmatched probe rows; {@link JoinTypes#LEFT} keeps them.
 * <p>
 * {@link #executesOn()} says where it runs. PromQL's joins run on the coordinator: a one-to-one match fails on a build row that two
 * probe rows match, which only the coordinator, seeing every probe row, can check. An ES|QL join may run next to the left side's
 * rows, on the data nodes, which is why it is serialized: the data nodes get it with its build side's result, as a
 * {@link LocalRelation}, in the plan fragment they run.
 */
public class HashJoin extends Join implements SortPreserving {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(LogicalPlan.class, "HashJoin", HashJoin::new);

    /**
     * Nodes that can run a {@link HashJoin} sent to them in a plan fragment.
     */
    public static final TransportVersion ESQL_HASH_JOIN_ON_DATA_NODES = TransportVersion.fromName("esql_hash_join_on_data_nodes");

    /**
     * The command a hash join runs.
     * <p>
     * Serialized by ordinal: add new entries only at the end, and never reorder or remove one.
     */
    public enum Kind {
        /**
         * A PromQL one-to-one vector match: the build keys are unique, and a build row may match only one probe row. A repeated
         * build key or a second match of a build row fails.
         */
        PROMQL_ONE_TO_ONE(JoinTypes.INNER),
        /**
         * A PromQL many-to-one or one-to-many vector match ({@code group_left}, {@code group_right}): the build keys are unique and
         * the probe keys may repeat. A repeated build key fails.
         */
        PROMQL_MANY_TO_ONE(JoinTypes.INNER),
        /**
         * The ES|QL {@code LEFT OUTER JOIN} command. A probe row comes out once for each build row it matches. A null or multivalued
         * key matches nothing, as in {@code LOOKUP JOIN}, and a multivalued build key warns once, even if no probe key would have
         * matched it (see {@code RowInTableLookupOperator}).
         */
        ESQL_LEFT_OUTER_JOIN(JoinTypes.LEFT),
        /**
         * The ES|QL {@code INNER JOIN} command: as {@link #ESQL_LEFT_OUTER_JOIN}, but a probe row that matches nothing is dropped.
         */
        ESQL_INNER_JOIN(JoinTypes.INNER);

        private final JoinType joinType;

        Kind(JoinType joinType) {
            this.joinType = joinType;
        }
    }

    private final List<Attribute> addedFields;
    private final Kind kind;
    private volatile List<Attribute> lazyOutput;

    /**
     * A join that runs on the coordinator.
     */
    public HashJoin(
        Source source,
        LogicalPlan left,
        LogicalPlan right,
        List<Attribute> leftFields,
        List<Attribute> rightFields,
        List<Attribute> addedFields,
        Kind kind
    ) {
        this(source, left, right, leftFields, rightFields, addedFields, kind, ExecuteLocation.COORDINATOR);
    }

    public HashJoin(
        Source source,
        LogicalPlan left,
        LogicalPlan right,
        List<Attribute> leftFields,
        List<Attribute> rightFields,
        List<Attribute> addedFields,
        Kind kind,
        ExecuteLocation location
    ) {
        super(source, left, right, kind.joinType, leftFields, rightFields, null, location);
        this.addedFields = addedFields;
        this.kind = kind;
    }

    private HashJoin(StreamInput in) throws IOException {
        this(new Join(in), in.readNamedWriteableCollectionAsList(Attribute.class), in.readEnum(Kind.class));
    }

    private HashJoin(Join join, List<Attribute> addedFields, Kind kind) {
        this(
            join.source(),
            join.left(),
            join.right(),
            join.config().leftFields(),
            join.config().rightFields(),
            addedFields,
            kind,
            // Only the data nodes that run it get it.
            ExecuteLocation.ANY
        );
    }

    /**
     * Sends the join to the data nodes, once the session has replaced its build side with the result. The planner keeps the join
     * on the coordinator unless every node can read it (see {@link #ESQL_HASH_JOIN_ON_DATA_NODES}), so these checks only guard it.
     */
    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (executesOn() == ExecuteLocation.COORDINATOR) {
            throw new IllegalStateException("a hash join that runs on the coordinator is not sent to other nodes");
        }
        if (right() instanceof LocalRelation == false) {
            throw new IllegalStateException("a hash join is only sent to other nodes once its right side is replaced by its result");
        }
        if (out.getTransportVersion().supports(ESQL_HASH_JOIN_ON_DATA_NODES) == false) {
            throw new IllegalStateException("a hash join can't be sent to a node on transport version [" + out.getTransportVersion() + "]");
        }
        super.writeTo(out);
        out.writeNamedWriteableCollection(addedFields);
        out.writeEnum(kind);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public List<Attribute> leftFields() {
        return config().leftFields();
    }

    public List<Attribute> rightFields() {
        return config().rightFields();
    }

    public List<Attribute> addedFields() {
        return addedFields;
    }

    public Kind kind() {
        return kind;
    }

    /**
     * Whether a build row may match only one probe row, which fails on a second match at runtime.
     */
    public boolean unique() {
        return switch (kind) {
            case PROMQL_ONE_TO_ONE -> true;
            case PROMQL_MANY_TO_ONE, ESQL_LEFT_OUTER_JOIN, ESQL_INNER_JOIN -> false;
        };
    }

    /**
     * Whether the build side may repeat a key. Without it, building the lookup table fails on a repeated key.
     */
    public boolean repeatedKeys() {
        return switch (kind) {
            case PROMQL_ONE_TO_ONE, PROMQL_MANY_TO_ONE -> false;
            case ESQL_LEFT_OUTER_JOIN, ESQL_INNER_JOIN -> true;
        };
    }

    /**
     * The ES|QL command this join runs, which names it in the errors of its checks, or {@code null} for a PromQL vector match,
     * whose command checks it.
     */
    private String esqlCommand() {
        return switch (kind) {
            case PROMQL_ONE_TO_ONE, PROMQL_MANY_TO_ONE -> null;
            case ESQL_LEFT_OUTER_JOIN -> "LEFT OUTER JOIN";
            case ESQL_INNER_JOIN -> "INNER JOIN";
        };
    }

    /**
     * Whether {@code plan} is a hash join that runs an ES|QL command.
     */
    public static boolean isEsqlJoin(LogicalPlan plan) {
        return plan instanceof HashJoin hashJoin && hashJoin.esqlCommand() != null;
    }

    @Override
    public List<Attribute> output() {
        if (lazyOutput == null) {
            lazyOutput = mergeOutputAttributes(
                concat(right().output().stream().filter(not(rightFields()::contains)), leftFields().stream()).toList(),
                left().output().stream().filter(not(leftFields()::contains)).toList()
            );
        }
        return lazyOutput;
    }

    /**
     * The join's output, in its own order, with each column taken from {@code left} or {@code right} when they define it. A rule
     * that replaces the join with its left side and nulls for the right columns (see {@code PruneLeftJoinOnNullMatchingField}) passes
     * aliases for the right columns, which must stay aliases: the second and later right columns of a type point at the first one's
     * null.
     */
    @Override
    public List<NamedExpression> computeOutputExpressions(List<? extends NamedExpression> left, List<? extends NamedExpression> right) {
        Map<NameId, NamedExpression> byId = new HashMap<>(left.size() + right.size());
        for (NamedExpression column : left) {
            byId.put(column.id(), column);
        }
        for (NamedExpression column : right) {
            byId.put(column.id(), column);
        }
        List<NamedExpression> output = new ArrayList<>(output().size());
        for (Attribute attribute : output()) {
            output.add(byId.getOrDefault(attribute.id(), attribute));
        }
        return output;
    }

    /**
     * A PromQL vector match builds the join while it translates, before the analyzer resolves the operands. The build side's value
     * can then be a reference by name only, e.g. over a metric that a downsampled index maps as {@code aggregate_metric_double}.
     * Such a join is not resolved yet, so the analyzer binds the reference to the build side's column.
     */
    @Override
    public boolean expressionsResolved() {
        return hasUnresolvedAttribute(leftFields()) == false
            && hasUnresolvedAttribute(rightFields()) == false
            && hasUnresolvedAttribute(addedFields) == false;
    }

    private static boolean hasUnresolvedAttribute(List<Attribute> fields) {
        return fields.stream().anyMatch(UnresolvedAttribute.class::isInstance);
    }

    /**
     * Finds the first (bottom-up) {@link HashJoin} whose right subquery has not yet been replaced with results.
     */
    public static LogicalPlanTuple firstSubPlan(LogicalPlan optimizedPlan, Set<LocalRelation> subPlansResults) {
        var subPlanHolder = new Holder<LogicalPlan>();
        optimizedPlan.forEachUp(HashJoin.class, join -> {
            if (subPlanHolder.get() == null) {
                if ((join.right() instanceof LocalRelation lr && subPlansResults.contains(lr)) == false) {
                    subPlanHolder.set(join.right());
                }
            }
        });

        var subPlan = subPlanHolder.get();
        if (subPlan == null) {
            return null;
        }
        subPlan.setOptimized();
        // same instance held on the join's right side, so it doubles as the identity key used to substitute the
        // materialized result back into the main plan hence both tuple slots are the same.
        return new LogicalPlanTuple(subPlan, subPlan);
    }

    /**
     * Rebuilds the main plan after the right-side subquery has been materialized, replacing the matching HashJoin's right child with
     * the materialized local relation.
     */
    public static LogicalPlan newMainPlan(LogicalPlan optimizedPlan, LogicalPlanTuple subPlans, LocalRelation resultWrapper) {
        LogicalPlan newPlan = optimizedPlan.transformUp(
            HashJoin.class,
            join -> join.right() == subPlans.originalSubPlan() ? join.replaceRight(resultWrapper) : join
        );
        newPlan.setOptimized();
        return newPlan;
    }

    @Override
    public HashJoin replaceChildren(LogicalPlan left, LogicalPlan right) {
        return new HashJoin(source(), left, right, leftFields(), rightFields(), addedFields, kind, executesOn());
    }

    @Override
    protected NodeInfo<Join> info() {
        return NodeInfo.create(this, HashJoin::new, left(), right(), leftFields(), rightFields(), addedFields, kind, executesOn());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (super.equals(o) == false) {
            return false;
        }
        HashJoin hashJoin = (HashJoin) o;
        return kind == hashJoin.kind && addedFields.equals(hashJoin.addedFields);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), addedFields, kind);
    }

    /**
     * Checks the right side's columns of an ES|QL join: the hash join copies a matched row's columns with {@code Block#lookup},
     * which some block types do not implement. The optimizer has pruned the columns that nothing reads, except in a branch of a
     * {@code UNION ALL} or {@code FORK}, whose columns line up by position. A column dropped in the subquery is never returned.
     */
    @Override
    public void postOptimizationVerification(Failures failures) {
        super.postOptimizationVerification(failures);
        String command = esqlCommand();
        if (command == null) {
            return;
        }
        for (Attribute field : addedFields) {
            if (SUPPORTED_PAYLOAD_TYPES.contains(field.dataType()) == false) {
                failures.add(
                    fail(
                        field,
                        "{} cannot return column [{}] of type [{}]; remove it from the subquery with KEEP or DROP",
                        command,
                        field.name(),
                        field.dataType()
                    )
                );
            }
        }
    }

    /**
     * The types of right-side columns the join can copy into its output, whose blocks implement {@code Block#lookup}. Any other type
     * is rejected, so a new type stays unsupported until it is added here.
     */
    private static final Set<DataType> SUPPORTED_PAYLOAD_TYPES = EnumSet.of(
        UNSUPPORTED,
        NULL,
        BOOLEAN,
        COUNTER_LONG,
        COUNTER_INTEGER,
        COUNTER_DOUBLE,
        LONG,
        INTEGER,
        UNSIGNED_LONG,
        DOUBLE,
        SHORT,
        BYTE,
        FLOAT,
        HALF_FLOAT,
        SCALED_FLOAT,
        KEYWORD,
        TEXT,
        DATETIME,
        DATE_NANOS,
        IP,
        VERSION,
        OBJECT,
        SOURCE,
        DATE_PERIOD,
        TIME_DURATION,
        GEO_POINT,
        CARTESIAN_POINT,
        CARTESIAN_SHAPE,
        GEO_SHAPE,
        GEOHASH,
        GEOTILE,
        GEOHEX,
        TSID_DATA_TYPE,
        TIME_SERIES_METADATA_DATA_TYPE,
        HISTOGRAM,
        DENSE_VECTOR,
        FLATTENED
    );

    /**
     * Tuple holding the subplan to execute and the original plan node used as the identity key when substituting the result back.
     */
    public record LogicalPlanTuple(LogicalPlan subPlan, LogicalPlan originalSubPlan) {}
}
