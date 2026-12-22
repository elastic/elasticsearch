/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.inference;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.AbstractBWCSerializationTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.elasticsearch.common.xcontent.XContentHelper.stripWhitespace;
import static org.elasticsearch.inference.DecisionRequest.INFERENCE_API_DECISION_MULTI_PART_INPUT;
import static org.elasticsearch.inference.DecisionRequest.SUPPORTED_DECISION_DATA_TYPES;
import static org.elasticsearch.inference.InferenceString.URL_INPUT_FORMAT_SUPPORT_ADDED;
import static org.elasticsearch.inference.InferenceStringGroup.SUPPORTED_EMBEDDING_DATA_TYPES;
import static org.elasticsearch.test.BWCVersions.DEFAULT_BWC_VERSIONS;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class DecisionRequestTests extends AbstractBWCSerializationTestCase<DecisionRequest> {

    public void testParser_WithStringInput_UsesTextInput() throws IOException {
        var requestJson = """
            {
                "input": "I was charged twice for my order.",
                "task_settings": {
                    "questions": {
                        "is_urgent": {"type": "predicate", "instructions": "Does this need a response within the hour?"}
                    }
                }
            }
            """;
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var request = DecisionRequest.PARSER.apply(parser, null);
            assertThat(request.input(), is(new InferenceStringGroup("I was charged twice for my order.")));
            assertThat(
                request.taskSettings(),
                is(
                    Map.of(
                        "questions",
                        Map.of("is_urgent", Map.of("type", "predicate", "instructions", "Does this need a response within the hour?"))
                    )
                )
            );
        }
    }

    public void testParser_WithObjectInput_UsesInferenceString() throws IOException {
        var requestJson = """
            {
                "input": {"type": "image", "format": "base64", "value": "data:image/png;base64,abcd"}
            }
            """;
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var request = DecisionRequest.PARSER.apply(parser, null);
            assertThat(
                request.input(),
                is(new InferenceStringGroup(new InferenceString(DataType.IMAGE, DataFormat.BASE64, "data:image/png;base64,abcd")))
            );
            assertThat(request.taskSettings(), is(Map.of()));
        }
    }

    public void testParser_WithContentInput_KeepsThePartsInOrder() throws IOException {
        var requestJson = """
            {
                "input": {
                    "content": [
                        {"type": "text", "value": "Is this receipt for the order below?"},
                        {"type": "image", "format": "base64", "value": "data:image/png;base64,abcd"},
                        {"type": "text", "format": "text", "value": "Order 1234"}
                    ]
                }
            }
            """;
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var request = DecisionRequest.PARSER.apply(parser, null);
            assertThat(
                request.input(),
                is(
                    new InferenceStringGroup(
                        List.of(
                            InferenceString.ofText("Is this receipt for the order below?"),
                            new InferenceString(DataType.IMAGE, DataFormat.BASE64, "data:image/png;base64,abcd"),
                            InferenceString.ofText("Order 1234")
                        )
                    )
                )
            );
        }
    }

    public void testParser_WithSingleContent_IsTheSameAsStringInput() throws IOException {
        var content = "{\"type\": \"text\", \"value\": \"I was charged twice for my order.\"}";
        // A single content entry does not have to be wrapped in an array
        var requestJson = Strings.format("""
            {
                "input": {"content": %s}
            }
            """, randomBoolean() ? content : "[" + content + "]");
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            assertThat(DecisionRequest.PARSER.apply(parser, null), is(DecisionRequest.of("I was charged twice for my order.")));
        }
    }

    public void testParser_WithNonObjectEntryInContent_Throws() throws IOException {
        // An entry that is not an object, such as a string, must not be skipped silently when an object follows it
        var nonObjectEntry = randomFrom("\"second part\"", "1", "true", "null");
        var requestJson = Strings.format("""
            {
                "input": {"content": [{"type": "text", "value": "first part"}, %s, {"type": "text", "value": "third part"}]}
            }
            """, nonObjectEntry);
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var exception = expectThrows(XContentParseException.class, () -> DecisionRequest.PARSER.apply(parser, null));
            Throwable rootCause = exception;
            while (rootCause.getCause() != null) {
                rootCause = rootCause.getCause();
            }
            assertThat(rootCause.getMessage(), containsString("Expected an object with [type] and [value] but found"));
        }
    }

    public void testParser_WithEmptyContent_Throws() throws IOException {
        assertInputIsRejected("{\"content\": []}", "Field [input.content] cannot be an empty array");
    }

    public void testParser_WithContentCombinedWithSingleInputFields_Throws() throws IOException {
        var singleInputField = randomFrom("\"type\": \"text\"", "\"format\": \"text\"", "\"value\": \"second part\"");
        assertInputIsRejected(
            Strings.format("{\"content\": [{\"type\": \"text\", \"value\": \"first part\"}], %s}", singleInputField),
            "Field [input.content] cannot be combined with [type], [format] or [value]"
        );
    }

    public void testParser_WithObjectInputMissingTypeOrValue_Throws() throws IOException {
        var input = randomFrom(
            "{}",
            "{\"type\": \"text\"}",
            "{\"value\": \"some text\"}",
            "{\"format\": \"text\", \"value\": \"some text\"}"
        );
        assertInputIsRejected(input, "Field [input] must be a string, an object with [type] and [value], or an object with [content]");
    }

    public void testParser_WithUnsupportedDataTypeInContent_ThrowsNamingTheIndex() throws IOException {
        var unsupportedDataType = randomFrom(EnumSet.complementOf(EnumSet.copyOf(SUPPORTED_DECISION_DATA_TYPES)));
        var value = InferenceStringTests.convertToDataURIIfNeeded(unsupportedDataType, null, randomAlphanumericOfLength(10));
        assertInputIsRejected(
            Strings.format("""
                {"content": [{"type": "text", "value": "first part"}, {"type": "%s", "value": "%s"}]}""", unsupportedDataType, value),
            Strings.format(
                "Field [input.content] contains unsupported [type] value [%s] at index [1]. Supported values are [text, image]",
                unsupportedDataType
            )
        );
    }

    private void assertInputIsRejected(String inputJson, String expectedMessage) throws IOException {
        var requestJson = Strings.format("""
            {
                "input": %s
            }
            """, inputJson);
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var exception = expectThrows(XContentParseException.class, () -> DecisionRequest.PARSER.apply(parser, null));
            Throwable rootCause = exception;
            while (rootCause.getCause() != null) {
                rootCause = rootCause.getCause();
            }
            assertThat(rootCause, instanceOf(IllegalArgumentException.class));
            assertThat(rootCause.getMessage(), is(expectedMessage));
        }
    }

    public void testParser_WithUnsupportedDataType_Throws() throws IOException {
        var unsupportedDataType = randomFrom(EnumSet.complementOf(EnumSet.copyOf(SUPPORTED_DECISION_DATA_TYPES)));
        var value = InferenceStringTests.convertToDataURIIfNeeded(unsupportedDataType, null, randomAlphanumericOfLength(10));
        var requestJson = Strings.format("""
            {
                "input": {"type": "%s", "value": "%s"}
            }
            """, unsupportedDataType, value);
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var exception = expectThrows(XContentParseException.class, () -> DecisionRequest.PARSER.apply(parser, null));
            Throwable rootCause = exception;
            while (rootCause.getCause() != null) {
                rootCause = rootCause.getCause();
            }
            assertThat(rootCause, instanceOf(IllegalArgumentException.class));
            assertThat(rootCause.getMessage(), is(unsupportedDataTypeMessage(unsupportedDataType)));
        }
    }

    public void testParser_WithArrayInput_Throws() throws IOException {
        var requestJson = """
            {
                "input": ["first input", "second input"]
            }
            """;
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            expectThrows(XContentParseException.class, () -> DecisionRequest.PARSER.apply(parser, null));
        }
    }

    public void testParser_WithMissingInput_Throws() throws IOException {
        var requestJson = """
            {
                "task_settings": {}
            }
            """;
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var exception = expectThrows(IllegalArgumentException.class, () -> DecisionRequest.PARSER.apply(parser, null));
            assertThat(exception.getMessage(), containsString("Required [input]"));
        }
    }

    public void testConstructor_WithNullInput_Throws() {
        expectThrows(NullPointerException.class, () -> new DecisionRequest(null, Map.of()));
    }

    public void testConstructor_WithUnsupportedDataType_Throws() {
        // An InferenceStringGroup can only hold the data types that are supported as embedding inputs
        var unsupportedDataTypes = EnumSet.copyOf(SUPPORTED_EMBEDDING_DATA_TYPES);
        unsupportedDataTypes.removeAll(SUPPORTED_DECISION_DATA_TYPES);
        var unsupportedDataType = randomFrom(unsupportedDataTypes);
        var unsupportedInput = new InferenceStringGroup(InferenceStringTests.createRandomUsingDataTypes(EnumSet.of(unsupportedDataType)));

        var exception = expectThrows(IllegalArgumentException.class, () -> new DecisionRequest(unsupportedInput, Map.of()));
        assertThat(exception.getMessage(), is(unsupportedDataTypeMessage(unsupportedDataType)));
    }

    public void testToXContent_WithSinglePartInput_WritesTheContentObject() throws IOException {
        var request = DecisionRequest.of("I was charged twice for my order.");
        assertThat(toJson(request), is(stripWhitespace("""
            {
                "input": {"type": "text", "format": "text", "value": "I was charged twice for my order."}
            }""")));
    }

    public void testToXContent_WithMultiPartInput_WritesContent() throws IOException {
        var request = new DecisionRequest(
            new InferenceStringGroup(
                List.of(
                    InferenceString.ofText("first part"),
                    new InferenceString(DataType.IMAGE, DataFormat.BASE64, "data:image/png;base64,abcd")
                )
            ),
            null
        );
        assertThat(toJson(request), is(stripWhitespace("""
            {
                "input": {
                    "content": [
                        {"type": "text", "format": "text", "value": "first part"},
                        {"type": "image", "format": "base64", "value": "data:image/png;base64,abcd"}
                    ]
                }
            }""")));
    }

    private static String toJson(DecisionRequest request) throws IOException {
        try (var builder = XContentFactory.jsonBuilder()) {
            builder.startObject();
            request.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();
            return BytesReference.bytes(builder).utf8ToString();
        }
    }

    /**
     * Nodes that only know a single input can still be sent one, which they read as they always have, but they cannot be sent an input
     * with several parts. Versions before {@link InferenceString#URL_INPUT_FORMAT_SUPPORT_ADDED} are left out, as they also reject
     * URL-format inputs, which is tested by {@link InferenceStringTests}.
     */
    public void testBwcSerialization_BeforeMultiPartInput() throws IOException {
        var versions = DEFAULT_BWC_VERSIONS.stream()
            .filter(version -> version.supports(URL_INPUT_FORMAT_SUPPORT_ADDED))
            .filter(Predicate.not(version -> version.supports(INFERENCE_API_DECISION_MULTI_PART_INPUT)))
            .toList();
        for (int runs = 0; runs < NUMBER_OF_TEST_RUNS; runs++) {
            var request = createTestInstance();
            for (var version : versions) {
                if (request.input().containsMultipleInferenceStrings()) {
                    var exception = expectThrows(
                        ElasticsearchStatusException.class,
                        () -> copyWriteable(request, getNamedWriteableRegistry(), instanceReader(), version)
                    );
                    assertThat(exception.status(), is(RestStatus.BAD_REQUEST));
                    assertThat(
                        exception.getMessage(),
                        is(
                            "Cannot send a decision request whose input has multiple content entries to an older node. "
                                + "Please wait until all nodes are upgraded before using multiple content entries"
                        )
                    );
                } else {
                    assertBwcSerialization(request, version);
                }
            }
        }
    }

    public void testConstructor_WithNullTaskSettings_UsesMutableEmptyMap() {
        var request = DecisionRequest.of(randomAlphanumericOfLength(8));
        assertThat(request.taskSettings(), is(Map.of()));
        request.taskSettings().put("key", "value");
    }

    private static String unsupportedDataTypeMessage(DataType dataType) {
        return Strings.format("Field [input] contains unsupported [type] value [%s]. Supported values are [text, image]", dataType);
    }

    /**
     * Versions before {@link DecisionRequest#INFERENCE_API_DECISION_MULTI_PART_INPUT} throw an exception when serializing an input with
     * several parts, so we filter those out of the bwc versions to avoid test failures. Serialization to those versions is tested by
     * {@link #testBwcSerialization_BeforeMultiPartInput}.
     */
    @Override
    protected Collection<TransportVersion> bwcVersions() {
        return super.bwcVersions().stream().filter(version -> version.supports(INFERENCE_API_DECISION_MULTI_PART_INPUT)).toList();
    }

    @Override
    protected DecisionRequest mutateInstanceForVersion(DecisionRequest instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected DecisionRequest doParseInstance(XContentParser parser) throws IOException {
        return DecisionRequest.PARSER.parse(parser, null);
    }

    @Override
    protected Writeable.Reader<DecisionRequest> instanceReader() {
        return DecisionRequest::new;
    }

    @Override
    protected DecisionRequest createTestInstance() {
        return createRandom();
    }

    public static DecisionRequest createRandom() {
        return new DecisionRequest(randomInput(), randomTaskSettings());
    }

    private static InferenceStringGroup randomInput() {
        return randomInput(between(1, 3));
    }

    private static InferenceStringGroup randomInput(int parts) {
        return new InferenceStringGroup(
            randomList(parts, parts, () -> InferenceStringTests.createRandomUsingDataTypes(EnumSet.copyOf(SUPPORTED_DECISION_DATA_TYPES)))
        );
    }

    private static Map<String, Object> randomTaskSettings() {
        return randomMap(0, 3, () -> new Tuple<String, Object>(randomAlphanumericOfLength(8), randomAlphanumericOfLength(8)));
    }

    @Override
    protected DecisionRequest mutateInstance(DecisionRequest instance) throws IOException {
        var input = instance.input();
        var taskSettings = instance.taskSettings();
        switch (randomInt(1)) {
            case 0 -> input = randomValueOtherThan(input, () -> randomInput());
            case 1 -> taskSettings = randomValueOtherThan(taskSettings, DecisionRequestTests::randomTaskSettings);
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new DecisionRequest(input, taskSettings);
    }
}
