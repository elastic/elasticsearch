/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical.inference;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.DecisionQuestions;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.AliasTests;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
import org.elasticsearch.xpack.esql.plan.logical.inference.DecisionTestUtils;
import org.elasticsearch.xpack.esql.plan.physical.AbstractPhysicalPlanSerializationTests;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.io.IOException;
import java.util.List;

public class DecisionExecSerializationTests extends AbstractPhysicalPlanSerializationTests<DecisionExec> {

    @Override
    protected DecisionExec createTestInstance() {
        DecisionQuestions questions = DecisionTestUtils.randomDecisionQuestions();
        boolean confidence = randomBoolean();
        return new DecisionExec(
            randomSource(),
            randomChild(0),
            Literal.keyword(Source.EMPTY, randomIdentifier()),
            randomList(1, 3, AliasTests::randomAlias),
            questions,
            confidence,
            Decision.generatedAttributesFor(Source.EMPTY, questions, confidence),
            randomTimeout()
        );
    }

    @Override
    protected DecisionExec mutateInstance(DecisionExec instance) throws IOException {
        PhysicalPlan child = instance.child();
        Expression inferenceId = instance.inferenceId();
        List<Alias> inputFields = instance.inputFields();
        DecisionQuestions questions = instance.questions();
        boolean confidence = instance.confidence();
        List<Attribute> generated = instance.generatedAttributes();
        TimeValue timeout = instance.timeout();
        switch (between(0, 5)) {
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
            case 5 -> timeout = randomValueOtherThan(timeout, DecisionExecSerializationTests::randomTimeout);
        }
        return new DecisionExec(instance.source(), child, inferenceId, inputFields, questions, confidence, generated, timeout);
    }

    private static TimeValue randomTimeout() {
        return randomBoolean() ? null : TimeValue.timeValueMillis(randomLongBetween(1, 300_000));
    }
}
