/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.inference.decision;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.inference.DecisionQuestion;
import org.elasticsearch.inference.DecisionQuestions;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.core.inference.results.DecisionResults;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.inference.InferenceOperatorTestCase;
import org.elasticsearch.xpack.esql.inference.InferenceService;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
import org.hamcrest.Matcher;
import org.junit.Before;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.matchesRegex;

public class DecisionOperatorTests extends InferenceOperatorTestCase<DecisionResults> {
    private static final String SIMPLE_INFERENCE_ID = "test_decision";

    private static final DecisionQuestions QUESTIONS = new DecisionQuestions(
        new LinkedHashMap<>(
            Map.of(
                "escalate",
                new DecisionQuestion.Predicate("Escalate?"),
                "owner",
                new DecisionQuestion.Choice("Owner?", choices()),
                "urgency",
                new DecisionQuestion.Score("Urgency?", List.of(new DecisionQuestion.Level("low"), new DecisionQuestion.Level("high")))
            )
        )
    );

    private int inputChannel;
    private boolean confidence;

    private static Map<String, String> choices() {
        Map<String, String> choices = new LinkedHashMap<>();
        choices.put("short", "Even length");
        choices.put("long", null);
        return choices;
    }

    @Before
    public void initDecisionChannels() {
        inputChannel = between(0, inputsCount - 1);
        confidence = randomBoolean();
    }

    private List<Decision.OutputColumn> columns() {
        return Decision.outputColumns(QUESTIONS, confidence);
    }

    private DecisionOperator.Factory factory(InferenceService service, List<Integer> channels) {
        return new DecisionOperator.Factory(
            service,
            SIMPLE_INFERENCE_ID,
            channels.stream().map(c -> "f" + c).toList(),
            channels.stream().map(this::evaluatorFactory).toList(),
            QUESTIONS,
            columns(),
            null,
            new Source(1, 1, "DECISION"),
            true
        );
    }

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        return factory(mockedInferenceService(), List.of(inputChannel));
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        assertThat(results, hasSize(input.size()));
        for (int curPage = 0; curPage < input.size(); curPage++) {
            Page inputPage = input.get(curPage);
            Page resultPage = results.get(curPage);
            assertEquals(inputPage.getPositionCount(), resultPage.getPositionCount());
            assertEquals(inputPage.getBlockCount() + columns().size(), resultPage.getBlockCount());
            for (int channel = 0; channel < inputPage.getBlockCount(); channel++) {
                assertBlockContentEquals(inputPage.getBlock(channel), resultPage.getBlock(channel));
            }
        }
        assertAnswers(results, text -> false);
    }

    private void assertAnswers(List<Page> results, Predicate<String> failed) {
        List<Decision.OutputColumn> columns = columns();
        BlockStringReader reader = new BlockStringReader();
        for (Page resultPage : results) {
            int firstAnswer = resultPage.getBlockCount() - columns.size();
            BytesRefBlock inputBlock = resultPage.getBlock(inputChannel);
            for (int pos = 0; pos < resultPage.getPositionCount(); pos++) {
                String text = inputBlock.isNull(pos) ? null : reader.readString(inputBlock, pos);
                for (int c = 0; c < columns.size(); c++) {
                    Block block = resultPage.getBlock(firstAnswer + c);
                    if (text == null || failed.test(text)) {
                        assertTrue(block.isNull(pos));
                        continue;
                    }
                    Decision.OutputColumn column = columns.get(c);
                    if (column.dataType() == DataType.KEYWORD) {
                        assertThat(reader.readString((BytesRefBlock) block, pos), equalTo(expectedChoice(text)));
                    } else {
                        assertThat(((DoubleBlock) block).getDouble(pos), equalTo(expectedDouble(column, text)));
                    }
                }
            }
        }
    }

    private static String expectedChoice(String input) {
        return input.length() % 2 == 0 ? "short" : "long";
    }

    private static double expectedDouble(Decision.OutputColumn column, String input) {
        if (column.confidence()) {
            return column.type() == DecisionQuestion.Type.CHOICE ? 0.75 : 0.5;
        }
        return switch (column.type()) {
            case PREDICATE -> (input.length() % 10) / 10.0;
            case SCORE -> 0.25;
            case CHOICE -> throw new AssertionError("choice answers are strings");
        };
    }

    @Override
    protected DecisionResults mockInferenceResult(InferenceAction.Request request) {
        String input = request.getInput().getFirst();
        Map<String, DecisionResults.Answer> answers = new LinkedHashMap<>();
        answers.put("escalate", new DecisionResults.PredicateAnswer((input.length() % 10) / 10.0));
        answers.put("owner", new DecisionResults.ChoiceAnswer(expectedChoice(input), Map.of("short", 0.5, "long", 0.5), 0.75));
        answers.put("urgency", new DecisionResults.ScoreAnswer(0.25, Map.of("low", 0.75, "high", 0.25), 0.5));
        return new DecisionResults(answers);
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return expectedToStringOfSimple();
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return equalTo("DecisionOperator[inference_id=[" + SIMPLE_INFERENCE_ID + "]]");
    }

    public void testSeveralInputFieldsAreSentAsJson() {
        inputsCount = between(2, 10);
        Queue<String> sent = new ConcurrentLinkedQueue<>();
        InferenceService service = mockedInferenceService(inputs -> {
            sent.addAll(inputs);
            return false;
        }, new RuntimeException("unexpected"), null);

        DriverContext driverContext = driverContext();
        List<Page> results = new TestDriverRunner().builder(driverContext)
            .input(simpleInput(driverContext.blockFactory(), between(1, 100)))
            .run(factory(service, List.of(0, 1)));
        try {
            assertFalse(sent.isEmpty());
            for (String json : sent) {
                Map<String, Object> object = XContentHelper.convertToMap(XContentType.JSON.xContent(), json, true);
                assertThat(object.keySet(), containsInAnyOrder("f0", "f1"));
            }
        } finally {
            results.forEach(Page::releaseBlocks);
        }
    }

    public void testRowsWithOnlyNullOrBlankInputsAreNotSent() {
        Queue<String> sent = new ConcurrentLinkedQueue<>();
        InferenceService service = mockedInferenceService(inputs -> {
            sent.addAll(inputs);
            return false;
        }, new RuntimeException("unexpected"), null);

        DriverContext driverContext = driverContext();
        BytesRefBlock first;
        BytesRefBlock second;
        try (
            var firstBuilder = driverContext.blockFactory().newBytesRefBlockBuilder(4);
            var secondBuilder = driverContext.blockFactory().newBytesRefBlockBuilder(4)
        ) {
            firstBuilder.appendBytesRef(new BytesRef("")).appendNull().appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef(" "));
            secondBuilder.appendBytesRef(new BytesRef("  ")).appendNull().appendNull().appendBytesRef(new BytesRef("b"));
            first = firstBuilder.build();
            second = secondBuilder.build();
        }
        List<Page> results = new TestDriverRunner().builder(driverContext)
            .input(new Page(first, second))
            .run(factory(service, List.of(0, 1)));
        try {
            assertThat(results.stream().mapToInt(Page::getPositionCount).sum(), equalTo(4));
            List<Map<String, Object>> objects = sent.stream()
                .map(json -> XContentHelper.convertToMap(XContentType.JSON.xContent(), json, true))
                .toList();
            Map<String, Object> onlyFirst = new LinkedHashMap<>();
            onlyFirst.put("f0", "a");
            onlyFirst.put("f1", null);
            assertThat(objects, containsInAnyOrder(onlyFirst, Map.of("f0", " ", "f1", "b")));
        } finally {
            results.forEach(Page::releaseBlocks);
        }
    }

    public void testMultivaluedAndNullInputFieldsInTheJson() {
        Queue<String> sent = new ConcurrentLinkedQueue<>();
        InferenceService service = mockedInferenceService(inputs -> {
            sent.addAll(inputs);
            return false;
        }, new RuntimeException("unexpected"), null);

        DriverContext driverContext = driverContext();
        BytesRefBlock first;
        BytesRefBlock second;
        try (
            var firstBuilder = driverContext.blockFactory().newBytesRefBlockBuilder(3);
            var secondBuilder = driverContext.blockFactory().newBytesRefBlockBuilder(3)
        ) {
            firstBuilder.appendBytesRef(new BytesRef("a")).appendNull().appendNull();
            secondBuilder.beginPositionEntry()
                .appendBytesRef(new BytesRef("x"))
                .appendBytesRef(new BytesRef("y"))
                .endPositionEntry()
                .appendBytesRef(new BytesRef("z"))
                .appendNull();
            first = firstBuilder.build();
            second = secondBuilder.build();
        }
        List<Page> results = new TestDriverRunner().builder(driverContext)
            .input(new Page(first, second))
            .run(factory(service, List.of(0, 1)));
        try {
            assertThat(results.stream().mapToInt(Page::getPositionCount).sum(), equalTo(3));
            List<Map<String, Object>> objects = sent.stream()
                .map(json -> XContentHelper.convertToMap(XContentType.JSON.xContent(), json, true))
                .toList();
            Map<String, Object> withNull = new LinkedHashMap<>();
            withNull.put("f0", null);
            withNull.put("f1", "z");
            assertThat(objects, containsInAnyOrder(Map.of("f0", "a", "f1", "x\ny"), withNull));
        } finally {
            results.forEach(Page::releaseBlocks);
        }
    }

    public void testFailedRequestGivesNullAnswers() {
        inputChannel = 0;
        Predicate<String> failed = text -> text.startsWith("fail");
        InferenceService service = mockedInferenceService(
            inputs -> failed.test(inputs.getFirst()),
            new ElasticsearchException("Inference service unavailable"),
            null
        );
        DriverContext driverContext = driverContext();
        BytesRefBlock input;
        try (var builder = driverContext.blockFactory().newBytesRefBlockBuilder(3)) {
            input = builder.appendBytesRef(new BytesRef("succeeds"))
                .appendBytesRef(new BytesRef("fails"))
                .appendBytesRef(new BytesRef("succeeds too"))
                .build();
        }
        List<Page> results = new TestDriverRunner().builder(driverContext).input(input).run(factory(service, List.of(inputChannel)));
        try {
            assertThat(results.stream().mapToInt(Page::getPositionCount).sum(), equalTo(3));
            assertAnswers(results, failed);
            assertThat(
                collectWarnings(driverContext),
                hasItem(matchesRegex(".*evaluation of \\[DECISION\\] failed, treating result as null.*"))
            );
        } finally {
            results.forEach(Page::releaseBlocks);
        }
    }

    public void testCancellationFailsTheQuery() {
        InferenceService service = mockedInferenceService(new AtomicBoolean(true), new TaskCancelledException("cancelled"));
        DriverContext driverContext = driverContext();
        var runner = new TestDriverRunner().builder(driverContext).input(simpleInput(driverContext.blockFactory(), between(1, 100)));
        expectThrows(TaskCancelledException.class, () -> runner.run(factory(service, List.of(inputChannel))));
    }
}
