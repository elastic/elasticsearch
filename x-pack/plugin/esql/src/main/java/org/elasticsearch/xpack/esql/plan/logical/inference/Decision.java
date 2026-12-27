/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.inference;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.DecisionQuestion;
import org.elasticsearch.inference.DecisionQuestions;
import org.elasticsearch.inference.TaskType;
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
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.logical.DocPreserving;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static org.elasticsearch.xpack.esql.common.Failure.fail;
import static org.elasticsearch.xpack.esql.expression.NamedExpressions.mergeOutputAttributes;

/**
 * Answers questions about each row with a {@link TaskType#DECISION} endpoint, one request per row:
 * <pre>
 * DECISION urgent = PREDICATE("Is it urgent?"), team = CHOICE("Which team?", ["billing", "triage"])
 *   ON subject, body WITH {"inference_id": "my-endpoint"}
 * </pre>
 */
public class Decision extends InferencePlan<Decision> implements TelemetryAware, PostAnalysisVerificationAware, DocPreserving {

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        LogicalPlan.class,
        "Decision",
        Decision::readFrom
    );

    public static final TransportVersion ESQL_DECISION_COMMAND = TransportVersion.fromName("esql_decision_command");

    public static final String TIMEOUT_OPTION_NAME = "timeout";
    public static final String CONFIDENCE_OPTION_NAME = "confidence";
    public static final String CONFIDENCE_SUFFIX = "_confidence";

    /** The answer to {@code question}, or its confidence. */
    public record OutputColumn(String question, DecisionQuestion.Type type, boolean confidence) {
        public DataType dataType() {
            if (confidence) {
                return DataType.DOUBLE;
            }
            return switch (type) {
                case PREDICATE, SCORE -> DataType.DOUBLE;
                case CHOICE -> DataType.KEYWORD;
            };
        }

        public String name() {
            return confidence ? question + CONFIDENCE_SUFFIX : question;
        }
    }

    private final List<Alias> inputFields;
    private final DecisionQuestions questions;
    private final boolean confidence;
    private final List<Attribute> generatedAttributes;
    private volatile List<Attribute> lazyOutput;

    public Decision(Source source, LogicalPlan child, Expression rowLimit, List<Alias> inputFields, DecisionQuestions questions) {
        this(source, child, Literal.NULL, rowLimit, inputFields, questions, false, generatedAttributesFor(source, questions, false), null);
    }

    public Decision(
        Source source,
        LogicalPlan child,
        Expression inferenceId,
        Expression rowLimit,
        List<Alias> inputFields,
        DecisionQuestions questions,
        boolean confidence,
        List<Attribute> generatedAttributes,
        TimeValue timeout
    ) {
        super(source, child, inferenceId, rowLimit, timeout);
        this.inputFields = inputFields;
        this.questions = questions;
        this.confidence = confidence;
        this.generatedAttributes = generatedAttributes;
    }

    private static Decision readFrom(StreamInput in) throws IOException {
        Source source = Source.readFrom((PlanStreamInput) in);
        LogicalPlan child = in.readNamedWriteable(LogicalPlan.class);
        Expression inferenceId = in.readNamedWriteable(Expression.class);
        Expression rowLimit = in.readNamedWriteable(Expression.class);
        List<Alias> inputFields = in.readCollectionAsList(Alias::new);
        DecisionQuestions questions = new DecisionQuestions(in);
        boolean confidence = in.readBoolean();
        List<Attribute> generatedAttributes = in.readNamedWriteableCollectionAsList(Attribute.class);
        TimeValue timeout = in.readOptionalTimeValue();
        return new Decision(source, child, inferenceId, rowLimit, inputFields, questions, confidence, generatedAttributes, timeout);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeCollection(inputFields);
        questions.writeTo(out);
        out.writeBoolean(confidence);
        out.writeNamedWriteableCollection(generatedAttributes);
        out.writeOptionalTimeValue(timeout());
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public static List<OutputColumn> outputColumns(DecisionQuestions questions, boolean confidence) {
        List<OutputColumn> columns = new ArrayList<>();
        for (var question : questions.questions().entrySet()) {
            DecisionQuestion.Type type = question.getValue().type();
            columns.add(new OutputColumn(question.getKey(), type, false));
            if (confidence && type != DecisionQuestion.Type.PREDICATE) {
                columns.add(new OutputColumn(question.getKey(), type, true));
            }
        }
        return columns;
    }

    public static List<Attribute> generatedAttributesFor(Source source, DecisionQuestions questions, boolean confidence) {
        return outputColumns(questions, confidence).stream()
            .map(c -> (Attribute) new ReferenceAttribute(source, null, c.name(), c.dataType(), Nullability.TRUE, null, false))
            .toList();
    }

    @Override
    public void postAnalysisVerification(Failures failures) {
        // The analyzer converts a non-string input to a string, unless it only resolves in a later rule
        for (Alias input : inputFields) {
            if (input.resolved() && DataType.isString(input.dataType()) == false) {
                failures.add(
                    fail(
                        input,
                        "DECISION input [{}] must be a string, found [{}]; use TO_STRING",
                        input.name(),
                        input.dataType().typeName()
                    )
                );
            }
        }
        if (confidence == false) {
            return;
        }
        Set<String> inputNames = new HashSet<>();
        child().output().forEach(a -> inputNames.add(a.name()));
        for (OutputColumn column : outputColumns()) {
            if (column.confidence() == false) {
                continue;
            }
            String name = column.name();
            if (questions.questions().containsKey(name)) {
                failures.add(fail(this, "DECISION confidence column [{}] has the same name as question [{}]", name, name));
            } else if (inputNames.contains(name)) {
                failures.add(
                    fail(this, "DECISION confidence column [{}] has the same name as an existing column; rename that column", name)
                );
            }
        }
    }

    public List<Alias> inputFields() {
        return inputFields;
    }

    public DecisionQuestions questions() {
        return questions;
    }

    public boolean confidence() {
        return confidence;
    }

    public List<OutputColumn> outputColumns() {
        return outputColumns(questions, confidence);
    }

    @Override
    public List<Attribute> generatedAttributes() {
        return generatedAttributes;
    }

    @Override
    public Decision withGeneratedNames(List<String> newNames) {
        checkNumberOfNewNames(newNames);
        List<Attribute> renamed = new ArrayList<>(generatedAttributes.size());
        for (int i = 0; i < generatedAttributes.size(); i++) {
            Attribute attribute = generatedAttributes.get(i);
            String newName = newNames.get(i);
            renamed.add(newName.equals(attribute.name()) ? attribute : attribute.withName(newName).withId(new NameId()));
        }
        return new Decision(source(), child(), inferenceId(), rowLimit(), inputFields, questions, confidence, renamed, timeout());
    }

    public Decision withInputFields(List<Alias> newInputFields) {
        if (inputFields.equals(newInputFields)) {
            return this;
        }
        return new Decision(
            source(),
            child(),
            inferenceId(),
            rowLimit(),
            newInputFields,
            questions,
            confidence,
            generatedAttributes,
            timeout()
        );
    }

    public Decision withConfidence(boolean newConfidence) {
        if (confidence == newConfidence) {
            return this;
        }
        return new Decision(
            source(),
            child(),
            inferenceId(),
            rowLimit(),
            inputFields,
            questions,
            newConfidence,
            generatedAttributesFor(source(), questions, newConfidence),
            timeout()
        );
    }

    @Override
    public Decision withInferenceId(Expression newInferenceId) {
        if (inferenceId().equals(newInferenceId)) {
            return this;
        }
        return new Decision(
            source(),
            child(),
            newInferenceId,
            rowLimit(),
            inputFields,
            questions,
            confidence,
            generatedAttributes,
            timeout()
        );
    }

    @Override
    public Decision withTimeout(TimeValue newTimeout) {
        if (Objects.equals(timeout(), newTimeout)) {
            return this;
        }
        return new Decision(
            source(),
            child(),
            inferenceId(),
            rowLimit(),
            inputFields,
            questions,
            confidence,
            generatedAttributes,
            newTimeout
        );
    }

    @Override
    public Decision replaceChild(LogicalPlan newChild) {
        return new Decision(
            source(),
            newChild,
            inferenceId(),
            rowLimit(),
            inputFields,
            questions,
            confidence,
            generatedAttributes,
            timeout()
        );
    }

    @Override
    public List<String> validOptionNames() {
        return List.of(INFERENCE_ID_OPTION_NAME, TIMEOUT_OPTION_NAME, CONFIDENCE_OPTION_NAME);
    }

    @Override
    public TaskType taskType() {
        return TaskType.DECISION;
    }

    @Override
    public List<Attribute> output() {
        if (lazyOutput == null) {
            lazyOutput = mergeOutputAttributes(generatedAttributes, child().output());
        }
        return lazyOutput;
    }

    @Override
    protected AttributeSet computeReferences() {
        return Eval.computeReferences(inputFields);
    }

    @Override
    public boolean expressionsResolved() {
        return super.expressionsResolved() && Resolvables.resolved(inputFields);
    }

    @Override
    public boolean isFoldable() {
        return false;
    }

    @Override
    public String telemetryLabel() {
        return "DECISION";
    }

    @Override
    protected NodeInfo<? extends LogicalPlan> info() {
        return NodeInfo.create(
            this,
            Decision::new,
            child(),
            inferenceId(),
            rowLimit(),
            inputFields,
            questions,
            confidence,
            generatedAttributes,
            timeout()
        );
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        if (super.equals(o) == false) return false;
        Decision other = (Decision) o;
        return confidence == other.confidence
            && Objects.equals(inputFields, other.inputFields)
            && Objects.equals(questions, other.questions)
            && Objects.equals(generatedAttributes, other.generatedAttributes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), inputFields, questions, confidence, generatedAttributes);
    }
}
