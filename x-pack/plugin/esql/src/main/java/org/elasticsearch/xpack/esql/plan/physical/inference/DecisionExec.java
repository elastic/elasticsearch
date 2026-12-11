/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical.inference;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.DecisionQuestions;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.expression.NamedExpressions.mergeOutputAttributes;

/**
 * Physical counterpart of {@link Decision}.
 */
public class DecisionExec extends InferenceExec {

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        PhysicalPlan.class,
        "DecisionExec",
        DecisionExec::new
    );

    private final List<Alias> inputFields;
    private final DecisionQuestions questions;
    private final boolean confidence;
    private final List<Attribute> generatedAttributes;
    private final TimeValue timeout;
    private volatile List<Attribute> lazyOutput;

    public DecisionExec(
        Source source,
        PhysicalPlan child,
        Expression inferenceId,
        List<Alias> inputFields,
        DecisionQuestions questions,
        boolean confidence,
        List<Attribute> generatedAttributes,
        TimeValue timeout
    ) {
        super(source, child, inferenceId);
        this.inputFields = inputFields;
        this.questions = questions;
        this.confidence = confidence;
        this.generatedAttributes = generatedAttributes;
        this.timeout = timeout;
    }

    public DecisionExec(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(PhysicalPlan.class),
            in.readNamedWriteable(Expression.class),
            in.readCollectionAsList(Alias::new),
            new DecisionQuestions(in),
            in.readBoolean(),
            in.readNamedWriteableCollectionAsList(Attribute.class),
            in.readOptionalTimeValue()
        );
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeCollection(inputFields);
        questions.writeTo(out);
        out.writeBoolean(confidence);
        out.writeNamedWriteableCollection(generatedAttributes);
        out.writeOptionalTimeValue(timeout);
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

    public List<Attribute> generatedAttributes() {
        return generatedAttributes;
    }

    public List<Decision.OutputColumn> outputColumns() {
        return Decision.outputColumns(questions, confidence);
    }

    public TimeValue timeout() {
        return timeout;
    }

    @Override
    protected NodeInfo<? extends PhysicalPlan> info() {
        return NodeInfo.create(
            this,
            DecisionExec::new,
            child(),
            inferenceId(),
            inputFields,
            questions,
            confidence,
            generatedAttributes,
            timeout
        );
    }

    @Override
    public UnaryExec replaceChild(PhysicalPlan newChild) {
        return new DecisionExec(source(), newChild, inferenceId(), inputFields, questions, confidence, generatedAttributes, timeout);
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
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        if (super.equals(o) == false) return false;
        DecisionExec other = (DecisionExec) o;
        return confidence == other.confidence
            && Objects.equals(inputFields, other.inputFields)
            && Objects.equals(questions, other.questions)
            && Objects.equals(generatedAttributes, other.generatedAttributes)
            && Objects.equals(timeout, other.timeout);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), inputFields, questions, confidence, generatedAttributes, timeout);
    }
}
