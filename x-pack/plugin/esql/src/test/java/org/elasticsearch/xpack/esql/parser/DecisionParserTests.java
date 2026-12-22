/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.DecisionQuestion;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
import org.junit.Before;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class DecisionParserTests extends AbstractStatementParserTests {

    @Before
    public void requiresDecision() {
        assumeTrue("DECISION command required", EsqlCapabilities.Cap.DECISION_COMMAND.isEnabled());
    }

    public void testQuestions() {
        Decision decision = as(query("""
            FROM tickets
            | DECISION
                escalate = PREDICATE("Escalate?"),
                owner = CHOICE("Which team?", {"billing": "Charges", "triage": null}),
                urgency = SCORE("How blocked?", ["low", "high"])
              ON body
              WITH {"inference_id": "my-decider", "timeout": "30s"}
            """), Decision.class);

        Map<String, String> choices = new LinkedHashMap<>();
        choices.put("billing", "Charges");
        choices.put("triage", null);
        assertThat(
            decision.questions().questions(),
            equalTo(
                Map.of(
                    "escalate",
                    new DecisionQuestion.Predicate("Escalate?"),
                    "owner",
                    new DecisionQuestion.Choice("Which team?", choices),
                    "urgency",
                    new DecisionQuestion.Score(
                        "How blocked?",
                        List.of(new DecisionQuestion.Level("low"), new DecisionQuestion.Level("high"))
                    )
                )
            )
        );
        assertThat(decision.questions().questions().keySet(), contains("escalate", "owner", "urgency"));
        assertThat(decision.inferenceId(), equalTo(Literal.keyword(decision.inferenceId().source(), "my-decider")));
        assertThat(decision.timeout(), equalTo(TimeValue.timeValueSeconds(30)));
        assertThat(decision.inputFields().size(), equalTo(1));
        assertThat(decision.inputFields().getFirst().name(), equalTo("body"));
        assertThat(decision.generatedAttributes().stream().map(Attribute::name).toList(), contains("escalate", "owner", "urgency"));
        assertThat(
            decision.generatedAttributes().stream().map(Attribute::dataType).toList(),
            contains(DataType.DOUBLE, DataType.KEYWORD, DataType.DOUBLE)
        );
    }

    public void testScoreLevelDescriptions() {
        Decision decision = as(
            query(
                "ROW t = \"x\" | DECISION s = SCORE(\"How bad?\", {\"fine\": null, \"bad\": \"Down\"}) ON t WITH {\"inference_id\": \"d\"}"
            ),
            Decision.class
        );
        assertThat(
            decision.questions().questions().get("s"),
            equalTo(
                new DecisionQuestion.Score(
                    "How bad?",
                    List.of(new DecisionQuestion.Level("fine"), new DecisionQuestion.Level("bad", "Down"))
                )
            )
        );
    }

    public void testConfidence() {
        Decision decision = as(query("""
            ROW t = "x"
            | DECISION p = PREDICATE("P?"), c = CHOICE("C?", ["a", "b"]), s = SCORE("S?", ["lo", "hi"])
              ON t WITH {"inference_id": "d", "confidence": true}
            """), Decision.class);
        assertThat(
            decision.generatedAttributes().stream().map(Attribute::name).toList(),
            contains("p", "c", "c_confidence", "s", "s_confidence")
        );
    }

    public void testSeveralInputFields() {
        Decision decision = as(
            query("ROW a = 1, b = \"x\" | DECISION p = PREDICATE(\"P?\") ON a, text = CONCAT(b, b) WITH {\"inference_id\": \"d\"}"),
            Decision.class
        );
        assertThat(decision.inputFields().stream().map(f -> f.name()).toList(), contains("a", "text"));
        assertThat(decision.confidence(), equalTo(false));
        assertThat(decision.timeout(), nullValue());
    }

    public void testRowLimitFromSettings() {
        Settings settings = Settings.builder().put(InferenceSettings.DECISION_ROW_LIMIT_SETTING.getKey(), 7).build();
        Decision decision = as(
            processingCommand("DECISION p = PREDICATE(\"P?\") ON a WITH {\"inference_id\": \"d\"}", new QueryParams(), settings),
            Decision.class
        );
        assertThat(decision.rowLimit(), equalTo(Literal.integer(decision.source(), 7)));
    }

    public void testDisabled() {
        Settings settings = Settings.builder().put(InferenceSettings.DECISION_ENABLED_SETTING.getKey(), false).build();
        ParsingException e = expectThrows(
            ParsingException.class,
            () -> processingCommand("DECISION p = PREDICATE(\"P?\") ON a WITH {\"inference_id\": \"d\"}", new QueryParams(), settings)
        );
        assertThat(e.getMessage(), containsString("DECISION command is disabled"));
    }

    public void testErrors() {
        String with = " WITH {\"inference_id\": \"d\"}";
        expectError("ROW t = \"x\" | DECISION p = PREDICATE(\"P?\") ON t", "Missing mandatory option [inference_id] in DECISION");
        expectError("ROW t = \"x\" | DECISION PREDICATE(\"P?\") ON t" + with, "DECISION requires a name for each question");
        expectError(
            "ROW t = \"x\" | DECISION p = PREDICATE(\"P?\"), p = PREDICATE(\"Q?\") ON t" + with,
            "DECISION question [p] is defined more than once"
        );
        expectError("ROW t = \"x\" | DECISION p = LENGTH(t) ON t" + with, "DECISION questions must be PREDICATE, CHOICE or SCORE");
        expectError("ROW t = \"x\" | DECISION p = t ON t" + with, "DECISION questions must be PREDICATE, CHOICE or SCORE");
        expectError("ROW t = \"x\" | DECISION p = PREDICATE(t) ON t" + with, "PREDICATE in DECISION expects a string literal");
        expectError("ROW t = \"x\" | DECISION p = PREDICATE(\"P?\", \"Q\") ON t" + with, "PREDICATE in DECISION takes [1] arguments");
        expectError(
            "ROW t = \"x\" | DECISION c = CHOICE(\"C?\", [\"a\"]) ON t" + with,
            "Invalid CHOICE question in DECISION: Field [choices] must contain at least [2] choices, but found [1]"
        );
        expectError(
            "ROW t = \"x\" | DECISION s = SCORE(\"S?\", [\"a\", \"a\"]) ON t" + with,
            "Invalid SCORE question in DECISION: [a] is listed more than once"
        );
        expectError("ROW t = \"x\" | DECISION c = CHOICE(\"C?\", 1) ON t" + with, "CHOICE in DECISION expects a list of strings");
        expectError(
            "ROW t = \"x\" | DECISION p = PREDICATE(\"P?\") ON t WITH {\"inference_id\": \"d\", \"confidence\": \"yes\"}",
            "Option [confidence] in DECISION must be a boolean"
        );
        expectError(
            "ROW t = \"x\" | DECISION p = PREDICATE(\"P?\") ON t WITH {\"inference_id\": \"d\", \"limit\": 10}",
            "Invalid option [limit] in DECISION"
        );
    }
}
