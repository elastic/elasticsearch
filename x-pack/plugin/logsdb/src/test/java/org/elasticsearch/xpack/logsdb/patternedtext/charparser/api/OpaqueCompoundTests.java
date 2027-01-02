/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.CharParser;
import org.junit.BeforeClass;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * An opaque compound, such as the BGL node address {@code R02-M1-N0-C:J12-U11}, is one value made of several pieces. Typed piece
 * by piece it yields a different template for every combination of piece kinds, so it becomes one {@code %A} instead.
 *
 * <p>The compound is the maximal stretch of ASCII letters, digits and {@code -._:+/} around a keyword argument. It collapses only
 * when every argument in it is generic ({@code %I %F %H %A}), there are at least two arguments and at least one keyword, the
 * pieces are of at least two kinds (a short literal piece such as {@code C} or {@code NE} counts as a kind), and no literal piece is
 * a word of three or more characters. Structured compounds ({@code 0-23}, {@code 1.2.3}) and named ones ({@code worker-5}) keep
 * their typed pieces.
 */
public class OpaqueCompoundTests extends ESTestCase {

    private static CharParser parser;

    @BeforeClass
    public static void setUpParser() {
        parser = ParserFactory.createCharParser();
    }

    private static void assertPattern(String message, String expectedTemplate) throws ParseException {
        List<Argument<?>> arguments = parser.parse(message);
        StringBuilder template = new StringBuilder();
        Parser.constructTemplate(message, arguments, template);
        assertEquals(message, expectedTemplate, template.toString());
        // the template built during the parse must follow the collapse
        assertEquals(message, expectedTemplate, new String(parser.templateUtf8(), 0, parser.templateUtf8Length(), StandardCharsets.UTF_8));
        assertEquals(message, TemplateId.of(expectedTemplate), parser.templateId().asString());
    }

    public void testHeterogeneousCompoundCollapsesToKeyword() throws ParseException {
        assertPattern("x R02-M1-N0-C y", "x %A y");
        assertPattern("x R02-M1-N0-NE y", "x %A y");
        assertPattern("x R02-M1-N0-C-NE y", "x %A y");
        assertPattern("x R02-M1-N0-C:J12-U11 y", "x %A y");
    }

    public void testCollapsedKeywordCoversTheWholeCompound() throws ParseException {
        String message = "node R02-M1-N0-C:J12-U11 failed";
        List<Argument<?>> arguments = parser.parse(message);
        assertEquals(1, arguments.size());
        assertEquals("R02-M1-N0-C:J12-U11", arguments.getFirst().value());
    }

    public void testBoundaryCharactersAndEdgeDelimitersStayOutside() throws ParseException {
        assertPattern("x [R02-M1-N0-C] y", "x [%A] y");
        assertPattern("x R02-M1-N0-C: y", "x %A: y");
        assertPattern("x id=R02-M1-N0-C y", "x id=%A y");
    }

    public void testHomogeneousCompoundNotCollapsed() throws ParseException {
        assertPattern("x 0-23 y", "x %I-%I y");
        assertPattern("x 1.2.3 y", "x %I.%I.%I y");
        assertPattern("x 1-2-3 y", "x %I-%I-%I y");
        // two keyword pieces and nothing else: one kind
        assertPattern("x 1z-2z y", "x %A-%A y");
        assertPattern("x R02-M1 y", "x %A-%A y");
    }

    public void testWordLiteralBlocksCollapse() throws ParseException {
        assertPattern("x worker-5 y", "x worker-%I y");
        assertPattern("x worker-5z y", "x worker-%A y");
        assertPattern("x node-R02 y", "x node-%A y");
        assertPattern("x node-R02-7 y", "x node-%A-%I y");
    }

    public void testSingleVariableNotCollapsed() throws ParseException {
        assertPattern("x xy12.zt y", "x %A.zt y");
    }

    public void testStructuredValuesAreNeverAbsorbed() throws ParseException {
        assertPattern("x req-123e4567-e89b-12d3-a456-426614174000 y", "x req-%U y");
        assertPattern("x R02x-10.0.0.1 y", "x %A-%4 y");
    }

    public void testNoKeywordNoCollapse() throws ParseException {
        assertPattern("x a1-7-3.5 y", "x %H-%I-%F y");
    }
}
