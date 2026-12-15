/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.inference;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.GeneratingPlan;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.SortAgnostic;
import org.elasticsearch.xpack.esql.plan.logical.SortPreserving;
import org.elasticsearch.xpack.esql.plan.logical.Streaming;
import org.elasticsearch.xpack.esql.plan.logical.SurrogateLogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;

import java.io.IOException;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;

public abstract class InferencePlan<PlanType extends InferencePlan<PlanType>> extends UnaryPlan
    implements
        Streaming,
        SortAgnostic,
        SortPreserving,
        GeneratingPlan<InferencePlan<PlanType>>,
        ExecutesOn.Coordinator,
        SurrogateLogicalPlan {

    protected static final TransportVersion ESQL_INFERENCE_ROW_LIMIT = TransportVersion.fromName("esql_inference_row_limit");
    public static final TransportVersion ESQL_INFERENCE_ACCEPT_TIMEOUT = TransportVersion.fromName("esql_inference_accept_timeout");
    public static final TransportVersion ESQL_DENSE_VECTOR_TYPE_OPTION = TransportVersion.fromName("esql_dense_vector_type_option");
    public static final TransportVersion ESQL_DENSE_VECTOR_FALLBACK_INFERENCE_ID = TransportVersion.fromName(
        "esql_dense_vector_fallback_inference_id"
    );
    public static final TransportVersion ESQL_DENSE_VECTOR_OUTPUT_NAMING = TransportVersion.fromName("esql_dense_vector_output_naming");
    public static final TransportVersion ESQL_RERANK_SCORING = TransportVersion.fromName("esql_rerank_scoring");

    public static final String INFERENCE_ID_OPTION_NAME = "inference_id";
    public static final List<String> VALID_INFERENCE_OPTION_NAMES = List.of(INFERENCE_ID_OPTION_NAME);

    private final Expression inferenceId;
    private final Expression rowLimit;
    private final TimeValue timeout;

    protected InferencePlan(Source source, LogicalPlan child, Expression inferenceId, Expression rowLimit, TimeValue timeout) {
        super(source, child);
        this.inferenceId = inferenceId;
        this.rowLimit = rowLimit;
        this.timeout = timeout;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(child());
        out.writeNamedWriteable(inferenceId());
        if (out.getTransportVersion().supports(ESQL_INFERENCE_ROW_LIMIT)) {
            out.writeNamedWriteable(rowLimit());
        }
    }

    public Expression inferenceId() {
        return inferenceId;
    }

    public Expression rowLimit() {
        return rowLimit;
    }

    public TimeValue timeout() {
        return timeout;
    }

    @Override
    public boolean expressionsResolved() {
        return inferenceId.resolved() && rowLimit.resolved();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        if (super.equals(o) == false) return false;
        InferencePlan<?> other = (InferencePlan<?>) o;
        return Objects.equals(inferenceId(), other.inferenceId())
            && Objects.equals(rowLimit(), other.rowLimit())
            && Objects.equals(timeout(), other.timeout());
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), inferenceId(), rowLimit(), timeout());
    }

    @Override
    public LogicalPlan surrogate() {
        return this.replaceChild(new Limit(source(), rowLimit(), child()));
    }

    public abstract TaskType taskType();

    /**
     * The inference endpoint task types this plan can run against. Analysis rejects an endpoint whose task type is not in this set.
     * Defaults to the single {@link #taskType()}; plans that accept more than one task type override this.
     * <p>
     * Returns an {@link EnumSet} so that iteration follows declaration order: the set is rendered into a user-facing error
     * message, which would otherwise list the types differently from one JVM to the next.
     * </p>
     */
    public EnumSet<TaskType> acceptedTaskTypes() {
        return EnumSet.of(taskType());
    }

    /**
     * The endpoint ids pre-analysis resolves for this plan, so that analysis finds each of them in the resolution it is given.
     * Defaults to the single {@link #inferenceId()}; plans that choose their endpoint from several candidates override this to list
     * them all, since inference resolution runs once and an id absent from it cannot be validated afterwards.
     */
    public List<String> candidateInferenceIds() {
        return List.of(BytesRefs.toString(inferenceId().fold(FoldContext.small())));
    }

    public abstract PlanType withInferenceId(Expression newInferenceId);

    public abstract PlanType withTimeout(TimeValue newTimeout);

    public PlanType withInferenceResolutionError(String inferenceId, String error) {
        return withInferenceId(new UnresolvedAttribute(inferenceId().source(), inferenceId, error));
    }

    public List<String> validOptionNames() {
        return VALID_INFERENCE_OPTION_NAMES;
    }

    /**
     * Checks if this InferencePlan is foldable (all input expressions are foldable).
     * A plan is foldable if all its input expressions can be evaluated statically.
     */
    public abstract boolean isFoldable();
}
