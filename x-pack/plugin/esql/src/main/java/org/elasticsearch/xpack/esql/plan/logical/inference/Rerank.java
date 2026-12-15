/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.inference;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.metadata.EndpointMetadata.RerankScoring;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisVerificationAware;
import org.elasticsearch.xpack.esql.capabilities.TelemetryAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.capabilities.Resolvables;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.logical.DocPreserving;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.common.Failure.fail;
import static org.elasticsearch.xpack.esql.expression.NamedExpressions.mergeOutputAttributes;
import static org.elasticsearch.xpack.esql.inference.InferenceSettings.RERANK_ROW_LIMIT_SETTING;

public class Rerank extends InferencePlan<Rerank> implements PostAnalysisVerificationAware, TelemetryAware, DocPreserving {

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(LogicalPlan.class, "Rerank", Rerank::new);

    public static final String TIMEOUT_OPTION_NAME = "timeout";

    private static final Literal DEFAULT_ROW_LIMIT = Literal.integer(Source.EMPTY, RERANK_ROW_LIMIT_SETTING.getDefault(Settings.EMPTY));
    private static final String DEFAULT_INFERENCE_ID = ".rerank-v1-elasticsearch";

    private final Attribute scoreAttribute;
    private final Expression queryText;
    private final List<Alias> rerankFields;
    /**
     * How the resolved inference endpoint's reranker scores documents. This is {@code null} until the analyzer resolves
     * the endpoint. It is also null after endpoint resolution in the case when the endpoint doesn't provide
     * the relevant metadata.
     */
    @Nullable
    private final RerankScoring scoring;
    private volatile List<Attribute> lazyOutput;

    public Rerank(
        Source source,
        LogicalPlan child,
        Expression rowLimit,
        Expression queryText,
        List<Alias> rerankFields,
        Attribute scoreAttribute
    ) {
        this(source, child, Literal.keyword(Source.EMPTY, DEFAULT_INFERENCE_ID), rowLimit, queryText, rerankFields, scoreAttribute, null);
    }

    public Rerank(
        Source source,
        LogicalPlan child,
        Expression inferenceId,
        Expression rowLimit,
        Expression queryText,
        List<Alias> rerankFields,
        Attribute scoreAttribute
    ) {
        this(source, child, inferenceId, rowLimit, queryText, rerankFields, scoreAttribute, null);
    }

    public Rerank(
        Source source,
        LogicalPlan child,
        Expression inferenceId,
        Expression rowLimit,
        Expression queryText,
        List<Alias> rerankFields,
        Attribute scoreAttribute,
        TimeValue timeout
    ) {
        this(source, child, inferenceId, rowLimit, queryText, rerankFields, scoreAttribute, timeout, null);
    }

    public Rerank(
        Source source,
        LogicalPlan child,
        Expression inferenceId,
        Expression rowLimit,
        Expression queryText,
        List<Alias> rerankFields,
        Attribute scoreAttribute,
        TimeValue timeout,
        @Nullable RerankScoring scoring
    ) {
        super(source, child, inferenceId, rowLimit, timeout);
        this.queryText = queryText;
        this.rerankFields = rerankFields;
        this.scoreAttribute = scoreAttribute;
        this.scoring = scoring;
    }

    public Rerank(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(LogicalPlan.class),
            in.readNamedWriteable(Expression.class),
            in.getTransportVersion().supports(ESQL_INFERENCE_ROW_LIMIT) ? in.readNamedWriteable(Expression.class) : DEFAULT_ROW_LIMIT,
            in.readNamedWriteable(Expression.class),
            in.readCollectionAsList(Alias::new),
            in.readNamedWriteable(Attribute.class),
            in.getTransportVersion().supports(ESQL_INFERENCE_ACCEPT_TIMEOUT) ? in.readOptionalTimeValue() : null,
            in.getTransportVersion().supports(ESQL_RERANK_SCORING) ? in.readOptionalEnum(RerankScoring.class) : null
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeNamedWriteable(queryText);
        out.writeCollection(rerankFields());
        out.writeNamedWriteable(scoreAttribute);
        if (out.getTransportVersion().supports(ESQL_INFERENCE_ACCEPT_TIMEOUT)) {
            out.writeOptionalTimeValue(timeout());
        }
        if (out.getTransportVersion().supports(ESQL_RERANK_SCORING)) {
            out.writeOptionalEnum(scoring);
        }
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public Expression queryText() {
        return queryText;
    }

    public List<Alias> rerankFields() {
        return rerankFields;
    }

    public Attribute scoreAttribute() {
        return scoreAttribute;
    }

    @Nullable
    public RerankScoring scoring() {
        return scoring;
    }

    public Rerank withScoring(@Nullable RerankScoring newScoring) {
        if (scoring == newScoring) {
            return this;
        }
        return new Rerank(source(), child(), inferenceId(), rowLimit(), queryText, rerankFields, scoreAttribute, timeout(), newScoring);
    }

    @Override
    public TaskType taskType() {
        return TaskType.RERANK;
    }

    @Override
    public List<String> validOptionNames() {
        return List.of(INFERENCE_ID_OPTION_NAME, TIMEOUT_OPTION_NAME);
    }

    @Override
    public Rerank withInferenceId(Expression newInferenceId) {
        if (inferenceId().equals(newInferenceId)) {
            return this;
        }
        return new Rerank(source(), child(), newInferenceId, rowLimit(), queryText, rerankFields, scoreAttribute, timeout(), scoring);
    }

    public Rerank withRerankFields(List<Alias> newRerankFields) {
        if (rerankFields.equals(newRerankFields)) {
            return this;
        }

        return new Rerank(source(), child(), inferenceId(), rowLimit(), queryText, newRerankFields, scoreAttribute, timeout(), scoring);
    }

    public Rerank withScoreAttribute(Attribute newScoreAttribute) {
        if (scoreAttribute.equals(newScoreAttribute)) {
            return this;
        }

        return new Rerank(source(), child(), inferenceId(), rowLimit(), queryText, rerankFields, newScoreAttribute, timeout(), scoring);
    }

    @Override
    public Rerank withTimeout(TimeValue newTimeout) {
        if (Objects.equals(timeout(), newTimeout)) {
            return this;
        }
        return new Rerank(source(), child(), inferenceId(), rowLimit(), queryText, rerankFields, scoreAttribute, newTimeout, scoring);
    }

    @Override
    public UnaryPlan replaceChild(LogicalPlan newChild) {
        return new Rerank(source(), newChild, inferenceId(), rowLimit(), queryText, rerankFields, scoreAttribute, timeout(), scoring);
    }

    @Override
    protected AttributeSet computeReferences() {
        return computeReferences(rerankFields);
    }

    public List<Attribute> generatedAttributes() {
        return List.of(scoreAttribute);
    }

    @Override
    public Rerank withGeneratedNames(List<String> newNames) {
        checkNumberOfNewNames(newNames);
        return new Rerank(
            source(),
            child(),
            inferenceId(),
            rowLimit(),
            queryText,
            rerankFields,
            this.renameScoreAttribute(newNames.get(0)),
            timeout(),
            scoring
        );
    }

    private Attribute renameScoreAttribute(String newName) {
        if (newName.equals(scoreAttribute.name())) {
            return scoreAttribute;
        }

        return scoreAttribute.withName(newName).withId(new NameId());
    }

    public static AttributeSet computeReferences(List<Alias> fields) {
        return Eval.computeReferences(fields);
    }

    public boolean isValidRerankField(Alias rerankField) {
        // Only supporting string datatypes for rerank fields
        return DataType.isString(rerankField.dataType());
    }

    @Override
    public boolean expressionsResolved() {
        return super.expressionsResolved() && queryText.resolved() && Resolvables.resolved(rerankFields) && scoreAttribute.resolved();
    }

    @Override
    public boolean isFoldable() {
        return false;
    }

    @Override
    protected NodeInfo<? extends LogicalPlan> info() {
        return NodeInfo.create(
            this,
            Rerank::new,
            child(),
            inferenceId(),
            rowLimit(),
            queryText,
            rerankFields,
            scoreAttribute,
            timeout(),
            scoring
        );
    }

    @Override
    public void postAnalysisVerification(Failures failures) {
        if (queryText.resolved()) {
            if (DataType.isString(queryText.dataType()) == false) {
                // Rerank only supports string as query
                failures.add(fail(queryText, "query must be a valid string in RERANK, found [{}]", queryText.source().text()));
            }

            if (queryText.foldable() == false) {
                // Rerank only supports string as query
                failures.add(fail(queryText, "query must be a constant, found [{}]", queryText.source().text()));
            }
        }

        // Rerank fields must be string types
        rerankFields.stream()
            .filter(Predicate.not(this::isValidRerankField))
            .forEach(
                rerankField -> failures.add(
                    fail(rerankField, "rerank field must be a valid string expression, found [{}]", rerankField.source().text())
                )
            );
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        if (super.equals(o) == false) return false;
        Rerank rerank = (Rerank) o;
        return Objects.equals(queryText, rerank.queryText)
            && Objects.equals(rerankFields, rerank.rerankFields)
            && Objects.equals(scoreAttribute, rerank.scoreAttribute)
            && scoring == rerank.scoring;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), queryText, rerankFields, scoreAttribute, scoring);
    }

    @Override
    public List<Attribute> output() {
        if (lazyOutput == null) {
            lazyOutput = mergeOutputAttributes(List.of(scoreAttribute), child().output());
        }
        return lazyOutput;
    }
}
