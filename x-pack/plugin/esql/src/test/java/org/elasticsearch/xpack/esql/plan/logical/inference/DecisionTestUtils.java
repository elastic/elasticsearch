/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.inference;

import org.elasticsearch.inference.DecisionQuestion;
import org.elasticsearch.inference.DecisionQuestions;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.ESTestCase.between;
import static org.elasticsearch.test.ESTestCase.randomAlphaOfLength;
import static org.elasticsearch.test.ESTestCase.randomBoolean;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.elasticsearch.test.ESTestCase.randomIdentifier;

public final class DecisionTestUtils {

    private DecisionTestUtils() {}

    public static DecisionQuestions randomDecisionQuestions() {
        Map<String, DecisionQuestion> questions = new LinkedHashMap<>();
        int count = between(1, 4);
        while (questions.size() < count) {
            questions.put(randomIdentifier(), randomDecisionQuestion());
        }
        return new DecisionQuestions(questions);
    }

    public static DecisionQuestion randomDecisionQuestion() {
        String instructions = randomAlphaOfLength(10);
        return switch (randomFrom(DecisionQuestion.Type.values())) {
            case PREDICATE -> new DecisionQuestion.Predicate(instructions);
            case CHOICE -> {
                Map<String, String> choices = new LinkedHashMap<>();
                int count = between(2, 4);
                while (choices.size() < count) {
                    choices.put(randomIdentifier(), randomBoolean() ? null : randomAlphaOfLength(8));
                }
                yield new DecisionQuestion.Choice(instructions, choices);
            }
            case SCORE -> {
                List<DecisionQuestion.Level> levels = new ArrayList<>();
                int count = between(2, 4);
                for (int i = 0; i < count; i++) {
                    levels.add(new DecisionQuestion.Level("level_" + i, randomBoolean() ? null : randomAlphaOfLength(8)));
                }
                yield new DecisionQuestion.Score(instructions, levels);
            }
        };
    }
}
