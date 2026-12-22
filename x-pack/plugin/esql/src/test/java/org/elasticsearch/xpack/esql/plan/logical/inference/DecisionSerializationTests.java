/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.inference;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.DecisionQuestions;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.AliasTests;
import org.elasticsearch.xpack.esql.plan.logical.AbstractLogicalPlanSerializationTests;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.io.IOException;
import java.util.List;

public class DecisionSerializationTests extends AbstractLogicalPlanSerializationTests<Decision> {

    @Override
    protected Decision createTestInstance() {
        DecisionQuestions questions = DecisionTestUtils.randomDecisionQuestions();
        boolean confidence = randomBoolean();
        return new Decision(
            randomSource(),
            randomChild(0),
            Literal.keyword(Source.EMPTY, randomIdentifier()),
            Literal.integer(Source.EMPTY, randomIntBetween(1, 1000)),
            randomList(1, 3, AliasTests::randomAlias),
            questions,
            confidence,
            Decision.generatedAttributesFor(Source.EMPTY, questions, confidence),
            randomTimeout()
        );
    }

    @Override
    protected Decision mutateInstance(Decision instance) throws IOException {
        LogicalPlan child = instance.child();
        Expression inferenceId = instance.inferenceId();
        Expression rowLimit = instance.rowLimit();
        List<Alias> inputFields = instance.inputFields();
        DecisionQuestions questions = instance.questions();
        boolean confidence = instance.confidence();
        List<Attribute> generated = instance.generatedAttributes();
        TimeValue timeout = instance.timeout();
        switch (between(0, 6)) {
            case 0 -> child = randomValueOtherThan(child, () -> randomChild(0));
            case 1 -> inferenceId = randomValueOtherThan(inferenceId, () -> Literal.keyword(Source.EMPTY, randomIdentifier()));
            case 2 -> inputFields = randomValueOtherThan(inputFields, () -> randomList(1, 3, AliasTests::randomAlias));
            case 3 -> {
                questions = randomValueOtherThan(questions, DecisionTestUtils::randomDecisionQuestions);
                generated = Decision.generatedAttributesFor(Source.EMPTY, questions, confidence);
            }
            case 4 -> {
                confidence = confidence == false;
                generated = Decision.generatedAttributesFor(Source.EMPTY, questions, confidence);
            }
            case 5 -> timeout = randomValueOtherThan(timeout, DecisionSerializationTests::randomTimeout);
            case 6 -> rowLimit = randomValueOtherThan(rowLimit, () -> Literal.integer(Source.EMPTY, randomIntBetween(1, 1000)));
        }
        return new Decision(instance.source(), child, inferenceId, rowLimit, inputFields, questions, confidence, generated, timeout);
    }

    static TimeValue randomTimeout() {
        return randomBoolean() ? null : TimeValue.timeValueMillis(randomLongBetween(1, 300_000));
    }
}
