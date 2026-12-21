/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function;

import net.nextencia.rrdiagram.grammar.model.Repetition;
import net.nextencia.rrdiagram.grammar.model.Sequence;
import net.nextencia.rrdiagram.grammar.model.SpecialSequence;

import org.elasticsearch.test.ESTestCase;

import java.util.Arrays;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class RailRoadDiagramTests extends ESTestCase {
    /**
     * Test a very simple single argument function
     */
    public void testToString() {
        var definition = TEST_FUNCTION_REGISTRY.resolveFunction("to_string");
        var rails = RailRoadDiagram.svgSequence(definition);
        var expressions = rails.getExpressions();
        var expected = List.of("(? TO_STRING ?)", "'('", "'field'", "')'");
        assertThat(RailRoadDiagram.functionSignatureText(definition, Set.of()), equalTo("TO_STRING(field)"));
        assertThat("Expression count", expressions.length, equalTo(expected.size()));
        for (int i = 0; i < expected.size(); i++) {
            assertThat("expression " + i, expressions[i].toString(), equalTo(expected.get(i)));
        }
        assertThat("First expression is a sequence", expressions[0], instanceOf(SpecialSequence.class));
    }

    /**
     * Test a simple two argument function
     */
    public void testStIntersects() {
        var definition = TEST_FUNCTION_REGISTRY.resolveFunction("st_intersects");
        var rails = RailRoadDiagram.svgSequence(definition);
        var expressions = rails.getExpressions();
        var expected = List.of("(? ST_INTERSECTS ?)", "'('", "'geomA'", "','", "'geomB'", "')'");
        assertThat(RailRoadDiagram.functionSignatureText(definition, Set.of()), equalTo("ST_INTERSECTS(geomA, geomB)"));
        assertThat("Expression count", expressions.length, equalTo(expected.size()));
        for (int i = 0; i < expected.size(); i++) {
            assertThat("expression " + i, expressions[i].toString(), equalTo(expected.get(i)));
        }
        assertThat("First expression is a sequence", expressions[0], instanceOf(SpecialSequence.class));
    }

    /**
     * Test a three argument function with the last argument optional
     */
    public void testMvSlice() {
        var definition = TEST_FUNCTION_REGISTRY.resolveFunction("mv_slice");
        var rails = RailRoadDiagram.svgSequence(definition);
        var expressions = rails.getExpressions();
        var expected = List.of("(? MV_SLICE ?)", "'('", "'field'", "','", "'start'", "[ ',' 'end' ]", "')'");
        assertThat(RailRoadDiagram.functionSignatureText(definition, Set.of()), equalTo("MV_SLICE(field, start[, end])"));
        assertThat("Expression count", expressions.length, equalTo(expected.size()));
        for (int i = 0; i < expected.size(); i++) {
            assertThat("expression " + i, expressions[i].toString(), equalTo(expected.get(i)));
        }
        assertThat("First expression is a sequence", expressions[0], instanceOf(SpecialSequence.class));
        assertThat("Sixth expression is a repetition", expressions[5], instanceOf(Repetition.class));
        var repetition = (Repetition) expressions[5];
        assertThat("Repetition min", repetition.getMinRepetitionCount(), equalTo(0));
        assertThat("Repetition max", repetition.getMaxRepetitionCount(), equalTo(1));
        var inner = repetition.getExpression();
        assertThat("Repetition inner is a sequence", inner, instanceOf(Sequence.class));
        var innerSeq = (Sequence) inner;
        var innerExpressions = innerSeq.getExpressions();
        assertThat("Repetition inner expression count", innerExpressions.length, equalTo(2));
        assertThat("Repetition inner expression 0", innerExpressions[0].toString(), equalTo("','"));
        assertThat("Repetition inner expression 1", innerExpressions[1].toString(), equalTo("'end'"));
    }

    /**
     * Test a five argument function with the last three arguments optional
     */
    public void testBucket() {
        var definition = TEST_FUNCTION_REGISTRY.resolveFunction("bucket");
        var rails = RailRoadDiagram.svgSequence(definition);
        var expressions = rails.getExpressions();
        var expected = List.of("(? BUCKET ?)", "'('", "'field'", "','", "'buckets'", "[ ',' 'from' ',' 'to' ',' 'options' ]", "')'");
        assertThat(
            "Without supported argument counts the optional arguments stay in one group, like the diagram",
            RailRoadDiagram.functionSignatureText(definition, Set.of()),
            equalTo("BUCKET(field, buckets[, from, to, options])")
        );
        assertThat(
            "from and to come as a pair, and options can follow them",
            RailRoadDiagram.functionSignatureText(definition, Set.of(2, 4, 5)),
            equalTo("BUCKET(field, buckets[, from, to[, options]])")
        );
        assertThat("Expression count", expressions.length, equalTo(expected.size()));
        for (int i = 0; i < expected.size(); i++) {
            assertThat("expression " + i, expressions[i].toString(), equalTo(expected.get(i)));
        }
        assertThat("First expression is a sequence", expressions[0], instanceOf(SpecialSequence.class));
        assertThat("Sixth expression is a repetition", expressions[5], instanceOf(Repetition.class));
        var repetition = (Repetition) expressions[5];
        assertThat("Repetition min", repetition.getMinRepetitionCount(), equalTo(0));
        assertThat("Repetition max", repetition.getMaxRepetitionCount(), equalTo(1));
        var inner = repetition.getExpression();
        assertThat("Repetition inner is a sequence", inner, instanceOf(Sequence.class));
        var innerSeq = (Sequence) inner;
        var innerExpressions = innerSeq.getExpressions();
        var innerExpected = List.of("','", "'from'", "','", "'to'", "','", "'options'");
        assertThat("Repetition inner expression count", innerExpressions.length, equalTo(innerExpected.size()));
        for (int i = 0; i < innerExpected.size(); i++) {
            assertThat("Repetition inner expression " + i, innerExpressions[i].toString(), equalTo(innerExpected.get(i)));
        }
    }

    /**
     * Test a two argument function with the first argument optional
     */
    public void testDateFormat() {
        var definition = TEST_FUNCTION_REGISTRY.resolveFunction("date_format");
        var rails = RailRoadDiagram.svgSequence(definition);
        var expressions = rails.getExpressions();
        var expected = List.of("(? DATE_FORMAT ?)", "'('", "[ 'dateFormat' ',' ]", "'date'", "')'");
        assertThat(RailRoadDiagram.functionSignatureText(definition, Set.of()), equalTo("DATE_FORMAT([dateFormat, ]date)"));
        assertThat("Expression count", expressions.length, equalTo(expected.size()));
        for (int i = 0; i < expected.size(); i++) {
            assertThat("expression " + i, expressions[i].toString(), equalTo(expected.get(i)));
        }
        assertThat("First expression is a sequence", expressions[0], instanceOf(SpecialSequence.class));
        assertThat("Third expression is a repetition", expressions[2], instanceOf(Repetition.class));
        var repetition = (Repetition) expressions[2];
        assertThat("Repetition min", repetition.getMinRepetitionCount(), equalTo(0));
        assertThat("Repetition max", repetition.getMaxRepetitionCount(), equalTo(1));
        var inner = repetition.getExpression();
        assertThat("Repetition inner is a sequence", inner, instanceOf(Sequence.class));
        var innerSeq = (Sequence) inner;
        var innerExpressions = innerSeq.getExpressions();
        var innerExpected = List.of("'dateFormat'", "','");
        assertThat("Repetition inner expression count", innerExpressions.length, equalTo(innerExpected.size()));
        for (int i = 0; i < innerExpected.size(); i++) {
            assertThat("Repetition inner expression " + i, innerExpressions[i].toString(), equalTo(innerExpected.get(i)));
        }
    }

    /**
     * Test optional arguments that can each be left off, including the first argument
     */
    public void testNestedOptionalArguments() {
        assertThat(
            RailRoadDiagram.functionSignatureText(TEST_FUNCTION_REGISTRY.resolveFunction("count"), Set.of(0, 1, 2)),
            equalTo("COUNT([field[, bucket]])")
        );
        assertThat(
            RailRoadDiagram.functionSignatureText(TEST_FUNCTION_REGISTRY.resolveFunction("top"), Set.of(2, 3, 4)),
            equalTo("TOP(field, limit[, order[, outputField]])")
        );
        assertThat(
            "A leading optional argument is not nested",
            RailRoadDiagram.functionSignatureText(TEST_FUNCTION_REGISTRY.resolveFunction("date_parse"), Set.of(1, 2, 3)),
            equalTo("DATE_PARSE([datePattern, ]dateString[, options])")
        );
    }

    /**
     * Test a function whose last argument repeats and must appear at least once
     */
    public void testCidrMatch() {
        var definition = TEST_FUNCTION_REGISTRY.resolveFunction("cidr_match");
        assertThat(RailRoadDiagram.functionSignatureText(definition, Set.of()), equalTo("CIDR_MATCH(ip, blockX, ...)"));
    }

    /**
     * Test a function whose only argument is optional and repeats
     */
    public void testWithout() {
        var definition = TEST_FUNCTION_REGISTRY.resolveFunction("without");
        var strings = Arrays.stream(RailRoadDiagram.svgSequence(definition).getExpressions()).map(Object::toString).toList();
        // The separator only appears between repeats, never before the first argument
        assertThat(strings, equalTo(List.of("(? WITHOUT ?)", "'('", "[ 'dimension' { ',' 'dimension' } ]", "')'")));
        assertThat(RailRoadDiagram.functionSignatureText(definition, Set.of()), equalTo("WITHOUT([dimension, ...])"));
    }

    /**
     * CASE repeats a pair of arguments, so its text signature is written by hand
     */
    public void testCase() {
        var definition = TEST_FUNCTION_REGISTRY.resolveFunction("case");
        assertThat(
            RailRoadDiagram.functionSignatureText(definition, Set.of()),
            equalTo("CASE(condition1, trueValue1[, condition2, trueValue2, ...][, elseValue])")
        );
    }

    public void testJsonString() {
        var definition = TEST_FUNCTION_REGISTRY.resolveFunction("json_string");
        var rails = RailRoadDiagram.svgSequence(definition);
        var expressions = rails.getExpressions();
        var strings = Arrays.stream(expressions).map(Object::toString).toList();
        var expected = List.of("(? JSON_STRING ?)", "'('", "'key' ',' 'value' { 'key' ',' 'value' }", "')'");
        assertThat(RailRoadDiagram.functionSignatureText(definition, Set.of()), equalTo("JSON_STRING(key1, value1[, key2, value2, ...])"));
        assertThat("JSON_STRING expression count", expressions.length, equalTo(expected.size()));
        for (int i = 0; i < expected.size(); i++) {
            assertThat("expression " + i, expressions[i].toString(), equalTo(expected.get(i)));
        }
        assertThat("First expression is a sequence", expressions[0], instanceOf(SpecialSequence.class));
        assertThat("Third expression is a repetition", expressions[2], instanceOf(Repetition.class));
        var repetition = (Repetition) expressions[2];
        assertThat("Repetition min", repetition.getMinRepetitionCount(), equalTo(1));
        assertThat("Repetition max", repetition.getMaxRepetitionCount(), equalTo(null));
        var inner = repetition.getExpression();
        assertThat("Repetition inner is a sequence", inner, instanceOf(Sequence.class));
        var innerSeq = (Sequence) inner;
        var innerExpressions = innerSeq.getExpressions();
        var innerExpected = List.of("'key'", "','", "'value'");
        assertThat("Repetition inner expression count", innerExpressions.length, equalTo(innerExpected.size()));
        for (int i = 0; i < innerExpected.size(); i++) {
            assertThat("Repetition inner expression " + i, innerExpressions[i].toString(), equalTo(innerExpected.get(i)));
        }
        assertThat(strings, equalTo(expected));
    }

    public void testCoalesce() {
        var definition = TEST_FUNCTION_REGISTRY.resolveFunction("coalesce");
        var rails = RailRoadDiagram.svgSequence(definition);
        var expressions = rails.getExpressions();
        var strings = Arrays.stream(expressions).map(Object::toString).toList();
        var expected = List.of("(? COALESCE ?)", "'('", "'first'", "{ ',' 'rest' }", "')'");
        assertThat(RailRoadDiagram.functionSignatureText(definition, Set.of()), equalTo("COALESCE(first[, rest, ...])"));
        assertThat("Coalesce expression count", expressions.length, equalTo(expected.size()));
        for (int i = 0; i < expected.size(); i++) {
            assertThat("expression " + i, expressions[i].toString(), equalTo(expected.get(i)));
        }
        assertThat("First expression is a sequence", expressions[0], instanceOf(SpecialSequence.class));
        assertThat("Fourth expression is a repetition", expressions[3], instanceOf(Repetition.class));
        var repetition = (Repetition) expressions[3];
        assertThat("Repetition min", repetition.getMinRepetitionCount(), equalTo(0));
        assertThat("Repetition max", repetition.getMaxRepetitionCount(), equalTo(null));
        var inner = repetition.getExpression();
        assertThat("Repetition inner is a sequence", inner, instanceOf(Sequence.class));
        var innerSeq = (Sequence) inner;
        var innerExpressions = innerSeq.getExpressions();
        assertThat("Repetition inner expression count", innerExpressions.length, equalTo(2));
        assertThat("Repetition inner expression 0", innerExpressions[0].toString(), equalTo("','"));
        assertThat("Repetition inner expression 1", innerExpressions[1].toString(), equalTo("'rest'"));
    }

}
