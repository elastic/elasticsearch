/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractXContentSerializingTestCase;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.nullValue;

public class AiIndexTests extends AbstractXContentSerializingTestCase<AiIndex> {

    public static AiIndex randomAiIndex() {
        return new AiIndex(
            randomIdentifier(),
            randomIdentifier(),
            randomProperties(),
            Instant.ofEpochMilli(randomLongBetween(0, 4_000_000_000_000L)),
            Instant.ofEpochMilli(randomLongBetween(0, 4_000_000_000_000L))
        );
    }

    public static AiIndexProperties randomProperties() {
        return new AiIndexProperties(
            randomBoolean() ? null : randomAlphaOfLength(20),
            randomBoolean(),
            randomBoolean() ? null : randomBoolean(),
            randomReference(),
            randomList(0, 3, AiIndexTests::randomReference),
            randomList(0, 3, AiIndexTests::randomReference),
            randomList(0, 3, AiIndexTests::randomReference),
            randomBoolean() ? null : randomFeedbackAnalysis(),
            randomBoolean() ? null : Map.of("enabled", randomBoolean(), "schedule", Map.of("interval", randomAlphaOfLength(3)))
        );
    }

    private static AiIndexReference randomReference() {
        return new AiIndexReference(randomAlphaOfLength(5), randomAlphaOfLength(10));
    }

    private static AiIndexFeedbackAnalysis randomFeedbackAnalysis() {
        return new AiIndexFeedbackAnalysis(
            randomBoolean(),
            randomBoolean() ? null : randomIdentifier(),
            randomBoolean() ? null : new AiIndexFeedbackAnalysis.Schedule(randomAlphaOfLength(3)),
            randomBoolean() ? null : new AiIndexFeedbackAnalysis.SignalTimeRange(randomAlphaOfLength(8), randomAlphaOfLength(7)),
            randomBoolean() ? null : randomAlphaOfLength(30),
            randomBoolean() ? null : randomList(0, 3, () -> randomAlphaOfLength(6))
        );
    }

    @Override
    protected Writeable.Reader<AiIndex> instanceReader() {
        return AiIndex::new;
    }

    @Override
    protected AiIndex createTestInstance() {
        return randomAiIndex();
    }

    @Override
    protected AiIndex mutateInstance(AiIndex instance) {
        return switch (between(0, 3)) {
            case 0 -> new AiIndex(
                randomValueOtherThan(instance.id(), AiIndexTests::randomIdentifier),
                instance.space(),
                instance.properties(),
                instance.dateCreated(),
                instance.dateModified()
            );
            case 1 -> new AiIndex(
                instance.id(),
                randomValueOtherThan(instance.space(), AiIndexTests::randomIdentifier),
                instance.properties(),
                instance.dateCreated(),
                instance.dateModified()
            );
            case 2 -> new AiIndex(
                instance.id(),
                instance.space(),
                randomValueOtherThan(instance.properties(), AiIndexTests::randomProperties),
                instance.dateCreated(),
                instance.dateModified()
            );
            case 3 -> new AiIndex(
                instance.id(),
                instance.space(),
                instance.properties(),
                instance.dateCreated(),
                instance.dateModified().plusMillis(1)
            );
            default -> throw new AssertionError("unexpected branch");
        };
    }

    @Override
    protected AiIndex doParseInstance(XContentParser parser) throws IOException {
        return AiIndex.fromXContent(parser);
    }

    @Override
    protected boolean supportsUnknownFields() {
        return false;
    }

    public void testToXContent() throws IOException {
        AiIndex aiIndex = new AiIndex(
            "customer_support",
            "default",
            new AiIndexProperties(
                null,
                false,
                null,
                new AiIndexReference("data_stream", "ai-index-ds-customer-support"),
                List.of(),
                List.of(new AiIndexReference("esql", "FROM support-cases | LIMIT 100")),
                List.of(),
                null,
                null
            ),
            Instant.parse("2026-09-22T12:00:00Z"),
            Instant.parse("2026-09-22T12:00:00Z")
        );
        assertThat(Strings.toString(aiIndex), equalTo("""
            {"id":"customer_support","space":"default","managed":false,\
            "dest":{"type":"data_stream","value":"ai-index-ds-customer-support"},"automations":[],\
            "sources":[{"type":"esql","value":"FROM support-cases | LIMIT 100"}],"traces":[],\
            "date_created":"2026-09-22T12:00:00.000Z","date_modified":"2026-09-22T12:00:00.000Z"}"""));
    }

    public void testPropertiesKeepDreamingAsSent() throws IOException {
        AiIndexProperties properties = parseProperties("""
            {
              "managed": true,
              "memory_enabled": true,
              "dest": { "type": "index", "value": ".ai-index-idx-elastic" },
              "automations": [],
              "sources": [],
              "traces": [],
              "dreaming": { "enabled": true, "entities": { "types": [ { "name": "customer" } ] } }
            }""");
        assertThat(properties.managed(), equalTo(true));
        assertThat(properties.memoryEnabled(), equalTo(true));
        assertThat(properties.description(), nullValue());
        assertThat(
            properties.dreaming(),
            equalTo(Map.of("enabled", true, "entities", Map.of("types", List.of(Map.of("name", "customer")))))
        );
    }

    public void testPropertiesRejectUnknownField() {
        XContentParseException e = expectThrows(XContentParseException.class, () -> parseProperties("""
            {
              "managed": false,
              "dest": { "type": "index", "value": "ai-index-idx-a" },
              "automations": [],
              "sources": [],
              "traces": [],
              "date_created": "2026-09-22T12:00:00.000Z"
            }"""));
        assertThat(e.getMessage(), containsString("unknown field [date_created]"));
    }

    public void testPropertiesRequireDest() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> parseProperties("""
            { "managed": false, "automations": [], "sources": [], "traces": [] }"""));
        assertThat(e.getMessage(), containsString("Required [dest]"));
    }

    public void testPropertiesValidation() {
        AiIndexProperties properties = new AiIndexProperties(
            null,
            false,
            null,
            new AiIndexReference("index", ""),
            List.of(),
            List.of(new AiIndexReference("", "FROM a")),
            List.of(),
            null,
            null
        );
        ActionRequestValidationException e = properties.validate(null);
        assertThat(e.validationErrors(), hasItems("[dest.value] cannot be empty", "[sources.type] cannot be empty"));
        assertThat(randomProperties().validate(null), nullValue());
    }

    public void testValidateIdentity() {
        assertThat(AiIndex.validateIdentity("a", "default", null), nullValue());
        assertThat(AiIndex.validateIdentity("", "default", null).validationErrors(), hasItems("[id] cannot be empty"));
        assertThat(AiIndex.validateIdentity("a", null, null).validationErrors(), hasItems("[space] is required"));
        assertThat(AiIndex.validateIdentity("a", "team:ops", null).validationErrors(), hasItems("[space] cannot contain [:]"));
    }

    public void testDocIdSeparatesSpaceFromId() {
        assertThat(AiIndex.docId("ops_logs", "team"), equalTo("team:ops_logs"));
        assertNotEquals(AiIndex.docId("ops_logs", "team"), AiIndex.docId("logs", "team_ops"));
    }

    private static AiIndexProperties parseProperties(String json) throws IOException {
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
            return AiIndexProperties.fromXContent(parser);
        }
    }
}
