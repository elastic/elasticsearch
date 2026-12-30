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
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.AbstractBWCSerializationTestCase;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.inference.DocumentExtractionRequest.SUPPORTED_DOCUMENT_EXTRACTION_DATA_TYPES;
import static org.elasticsearch.inference.InferenceString.EMBEDDING_AUDIO_VIDEO_PDF_INPUT_SUPPORT_ADDED;
import static org.elasticsearch.inference.InferenceString.HTML_INPUT_SUPPORT_ADDED;
import static org.elasticsearch.inference.InferenceString.URL_INPUT_FORMAT_SUPPORT_ADDED;
import static org.elasticsearch.inference.InferenceStringTests.TEST_DATA_URI;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

public class DocumentExtractionRequestTests extends AbstractBWCSerializationTestCase<DocumentExtractionRequest> {

    public void testParser_WithUnspecifiedFormat_UsesDefault() throws IOException {
        var requestJson = Strings.format("""
            {
                "input": [
                    {
                        "content": {"type": "pdf", "value": "%s"}
                    }
                ]
            }
            """, TEST_DATA_URI);
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var request = DocumentExtractionRequest.PARSER.apply(parser, null);
            assertThat(request.inputs(), is(List.of(new InferenceString(DataType.PDF, DataFormat.BASE64, TEST_DATA_URI))));
        }
    }

    public void testParser_WithHtmlAndUnspecifiedFormat_UsesUrlFormat() throws IOException {
        var url = "https://example.com/page.html";
        var requestJson = Strings.format("""
            {
                "input": [
                    {
                        "content": {"type": "html", "value": "%s"}
                    }
                ]
            }
            """, url);
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var request = DocumentExtractionRequest.PARSER.apply(parser, null);
            assertThat(request.inputs(), is(List.of(new InferenceString(DataType.HTML, DataFormat.URL, url))));
        }
    }

    public void testParser_WithUnsupportedDataType_Throws() throws IOException {
        var unsupportedDataType = randomFrom(EnumSet.complementOf(EnumSet.copyOf(SUPPORTED_DOCUMENT_EXTRACTION_DATA_TYPES)));
        var value = InferenceStringTests.convertToDataURIIfNeeded(unsupportedDataType, null, randomAlphanumericOfLength(10));
        var requestJson = Strings.format("""
            {
                "input": [
                    {
                        "content": {"type": "%s", "value": "%s"}
                    }
                ]
            }
            """, unsupportedDataType, value);
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var exception = expectThrows(XContentParseException.class, () -> DocumentExtractionRequest.PARSER.apply(parser, null));
            Throwable rootCause = exception;
            while (rootCause.getCause() != null) {
                rootCause = rootCause.getCause();
            }
            assertThat(rootCause, instanceOf(IllegalArgumentException.class));
            assertThat(rootCause.getMessage(), is(unsupportedDataTypeMessage(unsupportedDataType, 0)));
        }
    }

    public void testConstructor_WithNullInputs_Throws() {
        expectThrows(NullPointerException.class, () -> new DocumentExtractionRequest(null, Map.of()));
    }

    public void testConstructor_WithUnsupportedDataType_Throws() {
        var unsupportedDataType = randomFrom(EnumSet.complementOf(EnumSet.copyOf(SUPPORTED_DOCUMENT_EXTRACTION_DATA_TYPES)));
        var unsupportedInput = InferenceStringTests.createRandomUsingDataTypes(EnumSet.of(unsupportedDataType));
        var inputs = List.of(getRandomSupportedInferenceString(), unsupportedInput);

        var exception = expectThrows(IllegalArgumentException.class, () -> new DocumentExtractionRequest(inputs, Map.of()));
        assertThat(exception.getMessage(), is(unsupportedDataTypeMessage(unsupportedDataType, 1)));
    }

    private static String unsupportedDataTypeMessage(DataType dataType, int index) {
        return Strings.format(
            "Field [input] contains unsupported [type] value [%s] at index [%d]. Supported values are [image, pdf, html]",
            dataType,
            index
        );
    }

    public void testParser_WithMissingContentField_Throws() throws IOException {
        var requestJson = """
            {
                "input": [
                    {}
                ]
            }
            """;
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var exception = expectThrows(XContentParseException.class, () -> DocumentExtractionRequest.PARSER.apply(parser, null));
            assertThat(exception.getMessage(), containsString("failed to parse field [input]"));
        }
    }

    public void testParser_WithStringInput_Throws() throws IOException {
        var requestJson = """
            {
                "input": ["some text input"]
            }
            """;
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            expectThrows(XContentParseException.class, () -> DocumentExtractionRequest.PARSER.apply(parser, null));
        }
    }

    /**
     * An entry that is not an object, such as a string, must be rejected wherever it is in the array. In particular it must not be
     * skipped when it is followed by an object, as that would return fewer results than there are inputs.
     */
    public void testParser_WithNonObjectEntryInInput_Throws() throws IOException {
        var nonObjectEntry = randomFrom("\"some text\"", "1", "true", "null");
        var object = Strings.format("{\"content\": {\"type\": \"pdf\", \"value\": \"%s\"}}", TEST_DATA_URI);
        var input = randomFrom(
            List.of(nonObjectEntry),
            List.of(nonObjectEntry, object),
            List.of(object, nonObjectEntry),
            List.of(object, nonObjectEntry, object)
        );
        var requestJson = Strings.format("""
            {
                "input": [%s]
            }
            """, String.join(", ", input));
        try (var parser = createParser(JsonXContent.jsonXContent, requestJson)) {
            var exception = expectThrows(XContentParseException.class, () -> DocumentExtractionRequest.PARSER.apply(parser, null));
            assertThat(exception.getMessage(), containsString("[DocumentExtractionRequest] failed to parse field [input]"));
            assertThat(exception.getCause().getMessage(), containsString("Expected an object with [content] but found"));
        }
    }

    /**
     * Versions before {@link InferenceString#EMBEDDING_AUDIO_VIDEO_PDF_INPUT_SUPPORT_ADDED} throw an exception when serializing pdf
     * inputs, which every document extraction request may carry, and versions before
     * {@link InferenceString#URL_INPUT_FORMAT_SUPPORT_ADDED} throw an exception when serializing URL-format inputs, and versions before
     * {@link InferenceString#HTML_INPUT_SUPPORT_ADDED} throw an exception when serializing html inputs, so we filter those out of the bwc
     * versions to avoid test failures. The URL-format and html guards are tested directly by {@link #testUrlFormatIsNotBackwardsCompatible}
     * and {@link #testHtmlIsNotBackwardsCompatible}.
     */
    @Override
    protected Collection<TransportVersion> bwcVersions() {
        return super.bwcVersions().stream()
            .filter(version -> version.supports(EMBEDDING_AUDIO_VIDEO_PDF_INPUT_SUPPORT_ADDED))
            .filter(version -> version.supports(URL_INPUT_FORMAT_SUPPORT_ADDED))
            .filter(version -> version.supports(HTML_INPUT_SUPPORT_ADDED))
            .toList();
    }

    /**
     * Verifies that URL-format inputs cannot be sent to nodes that do not support {@link InferenceString#URL_INPUT_FORMAT_SUPPORT_ADDED}.
     * An {@link DataType#IMAGE} input is used since it pre-dates the audio/video/pdf gate, so the URL-specific error is always the one
     * raised on any pre-URL node.
     */
    public void testUrlFormatIsNotBackwardsCompatible() throws IOException {
        var urlRequest = DocumentExtractionRequest.of(
            List.of(new InferenceString(DataType.IMAGE, DataFormat.URL, "https://example.com/document.png"))
        );
        var preUrlVersions = super.bwcVersions().stream().filter(v -> v.supports(URL_INPUT_FORMAT_SUPPORT_ADDED) == false).toList();

        assertRequestNotBackwardsCompatible(
            preUrlVersions,
            urlRequest,
            "Cannot send an inference request with URL format inputs to an older node. "
                + "Please wait until all nodes are upgraded before using URL format inputs"
        );
    }

    /**
     * Verifies that html inputs cannot be sent to nodes that do not support {@link InferenceString#HTML_INPUT_SUPPORT_ADDED}. The html
     * guard is checked before the URL-format guard, so the html-specific error is raised on any pre-html node.
     */
    public void testHtmlIsNotBackwardsCompatible() throws IOException {
        var htmlRequest = DocumentExtractionRequest.of(
            List.of(new InferenceString(DataType.HTML, DataFormat.URL, "https://example.com/page.html"))
        );
        var preHtmlVersions = super.bwcVersions().stream().filter(v -> v.supports(HTML_INPUT_SUPPORT_ADDED) == false).toList();

        assertRequestNotBackwardsCompatible(
            preHtmlVersions,
            htmlRequest,
            "Cannot send an inference request with html inputs to an older node. "
                + "Please wait until all nodes are upgraded before using html inputs"
        );
    }

    @Override
    protected DocumentExtractionRequest mutateInstanceForVersion(DocumentExtractionRequest instance, TransportVersion version) {
        return instance;
    }

    @Override
    protected DocumentExtractionRequest doParseInstance(XContentParser parser) throws IOException {
        return DocumentExtractionRequest.PARSER.parse(parser, null);
    }

    @Override
    protected Writeable.Reader<DocumentExtractionRequest> instanceReader() {
        return DocumentExtractionRequest::new;
    }

    @Override
    protected DocumentExtractionRequest createTestInstance() {
        return createRandom();
    }

    public static DocumentExtractionRequest createRandom() {
        return new DocumentExtractionRequest(randomInputs(), randomTaskSettings());
    }

    private static Map<String, Object> randomTaskSettings() {
        return randomMap(0, 3, () -> new Tuple<String, Object>(randomAlphanumericOfLength(8), randomAlphanumericOfLength(8)));
    }

    private void assertRequestNotBackwardsCompatible(
        List<TransportVersion> unsupportedVersions,
        DocumentExtractionRequest request,
        String expectedMessage
    ) {
        for (var version : unsupportedVersions) {
            var ex = expectThrows(
                ElasticsearchStatusException.class,
                () -> copyWriteable(request, getNamedWriteableRegistry(), instanceReader(), version)
            );
            assertThat(ex.status(), is(RestStatus.BAD_REQUEST));
            assertThat(ex.getMessage(), is(expectedMessage));
        }
    }

    private static List<InferenceString> randomInputs() {
        var contents = new ArrayList<InferenceString>();
        for (int i = 0; i < randomIntBetween(1, 5); ++i) {
            contents.add(getRandomSupportedInferenceString());
        }
        return contents;
    }

    public static InferenceString getRandomSupportedInferenceString() {
        return InferenceStringTests.createRandomUsingDataTypes(EnumSet.copyOf(SUPPORTED_DOCUMENT_EXTRACTION_DATA_TYPES));
    }

    @Override
    protected DocumentExtractionRequest mutateInstance(DocumentExtractionRequest instance) throws IOException {
        var inputs = instance.inputs();
        var taskSettings = instance.taskSettings();
        switch (randomInt(1)) {
            case 0 -> inputs = randomValueOtherThan(inputs, DocumentExtractionRequestTests::randomInputs);
            case 1 -> taskSettings = randomValueOtherThan(taskSettings, DocumentExtractionRequestTests::randomTaskSettings);
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new DocumentExtractionRequest(inputs, taskSettings);
    }
}
