/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.textstructure.structurefinder;

import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.xpack.core.textstructure.structurefinder.TextStructure;

import java.util.Collections;

import static org.elasticsearch.grok.GrokBuiltinPatterns.ECS_COMPATIBILITY_V1;
import static org.hamcrest.Matchers.equalTo;

public class NdJsonTextStructureFinderTests extends TextStructureTestCase {

    private final TextStructureFinderFactory factory = new NdJsonTextStructureFinderFactory();

    public void testCreateConfigsGivenGoodJson() throws Exception {
        assertTrue(factory.canCreateFromSample(explanation, NDJSON_SAMPLE, 0.0));

        String charset = randomFrom(POSSIBLE_CHARSETS);
        Boolean hasByteOrderMarker = randomHasByteOrderMarker(charset);
        TextStructureFinder structureFinder = factory.createFromSample(
            explanation,
            NDJSON_SAMPLE,
            charset,
            hasByteOrderMarker,
            TextStructureFinderManager.DEFAULT_LINE_MERGE_SIZE_LIMIT,
            TextStructureOverrides.EMPTY_OVERRIDES,
            NOOP_TIMEOUT_CHECKER
        );

        TextStructure structure = structureFinder.getStructure();

        assertEquals(TextStructure.Format.NDJSON, structure.getFormat());
        assertEquals(charset, structure.getCharset());
        if (hasByteOrderMarker == null) {
            assertNull(structure.getHasByteOrderMarker());
        } else {
            assertEquals(hasByteOrderMarker, structure.getHasByteOrderMarker());
        }
        assertNull(structure.getExcludeLinesPattern());
        assertNull(structure.getMultilineStartPattern());
        assertNull(structure.getDelimiter());
        assertNull(structure.getQuote());
        assertNull(structure.getHasHeaderRow());
        assertNull(structure.getShouldTrimFields());
        assertNull(structure.getGrokPattern());
        assertEquals("timestamp", structure.getTimestampField());
        assertEquals(Collections.singletonList("UNIX_MS"), structure.getJodaTimestampFormats());
        assertEquals(Collections.singleton("properties"), structure.getMappings().keySet());
    }

    public void testEcsCompatibilityV1ShouldApplyToNonTimestampDateMappings() throws Exception {
        String sample = """
            {"@timestamp":"29-Aug-2021 12:03:33.578","otherdate":"29-Aug-2021 12:03:33.578"}
            {"@timestamp":"29-Aug-2021 12:03:33.578","otherdate":"29-Aug-2021 12:03:33.578"}
            """;
        TextStructureOverrides overrides = TextStructureOverrides.builder().setEcsCompatibility(ECS_COMPATIBILITY_V1).build();

        TextStructure structure = factory.createFromSample(
            explanation,
            sample,
            "UTF-8",
            null,
            TextStructureFinderManager.DEFAULT_LINE_MERGE_SIZE_LIMIT,
            overrides,
            NOOP_TIMEOUT_CHECKER
        ).getStructure();

        assertEquals("@timestamp", structure.getTimestampField());
        assertThat(XContentMapValues.extractValue("properties.@timestamp.type", structure.getMappings()), equalTo("date"));
        assertThat(XContentMapValues.extractValue("properties.otherdate.type", structure.getMappings()), equalTo("date"));

        // Control: with ECS compatibility off, the same value is not recognised as a date.
        TextStructure controlStructure = factory.createFromSample(
            explanation,
            sample,
            "UTF-8",
            null,
            TextStructureFinderManager.DEFAULT_LINE_MERGE_SIZE_LIMIT,
            TextStructureOverrides.EMPTY_OVERRIDES,
            NOOP_TIMEOUT_CHECKER
        ).getStructure();
        assertThat(XContentMapValues.extractValue("properties.otherdate.type", controlStructure.getMappings()), equalTo("keyword"));
    }
}
