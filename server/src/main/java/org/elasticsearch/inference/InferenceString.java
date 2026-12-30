/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.inference;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;

/**
 * This class represents a String which may be raw text, or the String representation of some other data such as an image in base64
 */
public record InferenceString(DataType dataType, DataFormat dataFormat, String value) implements Accountable, Writeable, ToXContentObject {
    public static final TransportVersion EMBEDDING_AUDIO_VIDEO_PDF_INPUT_SUPPORT_ADDED = TransportVersion.fromName(
        "inference_api_audio_video_pdf_support"
    );
    public static final TransportVersion URL_INPUT_FORMAT_SUPPORT_ADDED = TransportVersion.fromName(
        "inference_api_url_input_format_support"
    );
    public static final TransportVersion HTML_INPUT_SUPPORT_ADDED = TransportVersion.fromName("inference_api_html_input_support");

    // Caps regex cost regardless of total input size; real MIME types are well under this.
    static final int MAX_DATA_URI_PREFIX_LENGTH = 256;

    // Character classes stop at literal delimiters so matching is linear. RFC 2397 ";param=value" pairs get absorbed into the {subtype}
    // class.
    private static final Pattern DATA_URI_PATTERN = Pattern.compile("^data:[^/]+/[^,]+;base64,");
    private static final String DATA_SCHEME = "data";
    private static final String DATA_URI_PREFIX = DATA_SCHEME + ":";
    private static final String BASE64_MARKER = ";base64";

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(InferenceString.class);
    private static final long STRING_SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(String.class);
    // Conservative overhead for the DataType and DataFormat enum instances
    private static final long ENUM_OVERHEAD = RamUsageEstimator.shallowSizeOf(DataType.TEXT) + RamUsageEstimator.shallowSizeOf(
        DataFormat.TEXT
    );

    public static final String TYPE_FIELD = "type";
    public static final String FORMAT_FIELD = "format";
    public static final String VALUE_FIELD = "value";

    public static final ConstructingObjectParser<InferenceString, Void> PARSER = new ConstructingObjectParser<>(
        InferenceString.class.getSimpleName(),
        args -> new InferenceString((DataType) args[0], (DataFormat) args[1], (String) args[2])
    );
    static {
        PARSER.declareString(constructorArg(), DataType::fromString, new ParseField(TYPE_FIELD));
        PARSER.declareString(optionalConstructorArg(), DataFormat::fromString, new ParseField(FORMAT_FIELD));
        PARSER.declareString(constructorArg(), new ParseField(VALUE_FIELD));
    }

    /**
     * Parses the object the parser is on as an {@link InferenceString}. Use this for the entries of an array in place of
     * {@link #PARSER}, which, when it is not on the start of an object, moves on to the next token and so silently drops a value that is
     * followed by an object.
     *
     * @throws XContentParseException if the parser is not on the start of an object
     */
    public static InferenceString parseObject(XContentParser parser) throws IOException {
        var token = parser.currentToken();
        if (token != XContentParser.Token.START_OBJECT) {
            throw new XContentParseException(
                parser.getTokenLocation(),
                Strings.format("Expected an object with [%s] and [%s] but found [%s]", TYPE_FIELD, VALUE_FIELD, token)
            );
        }
        return PARSER.parse(parser, null);
    }

    /**
     * Convenience constructor for creating {@link InferenceString} with {@link DataType#TEXT} and {@link DataFormat#TEXT}
     */
    public static InferenceString ofText(String textValue) {
        return new InferenceString(DataType.TEXT, DataFormat.TEXT, textValue);
    }

    /**
     * Constructs an {@link InferenceString} with the given value and {@link DataType}, using the
     * default {@link DataFormat} for the data type
     *
     * @param dataType the type of data that the String represents
     * @param value    the String value
     */
    public InferenceString(DataType dataType, String value) {
        this(dataType, null, value);
    }

    /**
     * Constructs an {@link InferenceString} with the given value, {@link DataType} and {@link DataFormat}
     *
     * @param dataType   the type of data that the String represents
     * @param dataFormat the format of the data. If {@code null}, the default data format for the given type is used
     * @param value      the String value
     */
    public InferenceString(DataType dataType, @Nullable DataFormat dataFormat, String value) {
        this.dataType = Objects.requireNonNull(dataType);
        this.dataFormat = Objects.requireNonNullElse(dataFormat, this.dataType.getDefaultFormat());
        validateTypeAndFormat();
        this.value = Objects.requireNonNull(value);
        validateValueAgainstFormat();
    }

    private void validateTypeAndFormat() {
        if (dataType.getSupportedFormats().contains(dataFormat) == false) {
            throw new IllegalArgumentException(
                Strings.format(
                    "Data type [%s] does not support data format [%s], supported formats are %s",
                    dataType,
                    dataFormat,
                    dataType.getSupportedFormats()
                )
            );
        }
    }

    private void validateValueAgainstFormat() {
        if (dataFormat == DataFormat.BASE64 && tryParseDataUri(value) == null) {
            throw new IllegalArgumentException(
                "base64 inputs must be specified as data URIs with the format [data:{MIME-type};base64,...]"
            );
        } else if (dataFormat == DataFormat.URL) {
            validateURLFormat();
        }
    }

    private void validateURLFormat() {
        try {
            var uri = new URI(value);
            if (DATA_SCHEME.equalsIgnoreCase(uri.getScheme())) {
                throw new IllegalArgumentException("URL format inputs must not use the data URI scheme; use base64 format instead");
            }
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(
                Strings.format("URL format inputs must be valid URIs, but [%s] is not: %s", value, e.getReason())
            );
        }
    }

    /**
     * Parses {@code value} as a base64 data URI ({@code data:<media-type>;base64,<data>}) — the format every
     * {@link DataFormat#BASE64} input is required to use, since consumers need the declared media type. Returns the media type
     * exactly as declared (including any RFC 2397 parameters, e.g. {@code text/plain;charset=utf-8}) together with the base64
     * payload, or {@code null} when the value is not a valid base64 data URI, leaving it to callers to decide whether that is
     * an error.
     */
    @Nullable
    public static DataUri tryParseDataUri(String value) {
        var endOfURIPart = value.indexOf(',');
        // Fast-fail on missing or oversized URI part before the regex.
        if (endOfURIPart < 0
            || endOfURIPart >= MAX_DATA_URI_PREFIX_LENGTH
            || DATA_URI_PATTERN.matcher(value).region(0, endOfURIPart + 1).matches() == false) {
            return null;
        }
        return new DataUri(
            value.substring(DATA_URI_PREFIX.length(), endOfURIPart - BASE64_MARKER.length()),
            value.substring(endOfURIPart + 1)
        );
    }

    /**
     * The declared media type and base64 payload of a base64 data URI, as returned by {@link #tryParseDataUri(String)}.
     */
    public record DataUri(String mediaType, String base64Data) {}

    public InferenceString(StreamInput in) throws IOException {
        this(in.readEnum(DataType.class), in.readEnum(DataFormat.class), in.readString());
    }

    public boolean isText() {
        return DataType.TEXT.equals(dataType);
    }

    public boolean isImage() {
        return DataType.IMAGE.equals(dataType);
    }

    public boolean isAudio() {
        return DataType.AUDIO.equals(dataType);
    }

    public boolean isVideo() {
        return DataType.VIDEO.equals(dataType);
    }

    public boolean isPdf() {
        return DataType.PDF.equals(dataType);
    }

    public boolean isNonText() {
        return isText() == false;
    }

    /**
     * Converts a list of {@link String} to a list of {@link InferenceString} where all of the {@link InferenceString} are
     * {@link DataType#TEXT}.
     * <p>
     * <b>
     * This method should only be called in code paths that do not deal with multimodal inputs, i.e. code paths where all inputs are
     * guaranteed to be raw text, since it assumes that the {@link DataType} for every string is {@link DataType#TEXT}.
     *</b>
     * @param strings the strings to convert to {@link InferenceString}
     * @return a list of {@link InferenceString}
     */
    public static List<InferenceString> fromStringList(List<String> strings) {
        return strings.stream().map(InferenceString::ofText).toList();
    }

    /**
     * Converts a list of {@link InferenceString} to a list of {@link String}.
     * <p>
     * <b>
     * This method should only be called in code paths that do not deal with multimodal inputs, i.e. code paths where all inputs are
     * guaranteed to be raw text, since it discards the {@link DataType} associated with each input.
     *</b>
     * @param inferenceStrings The list of {@link InferenceString} to convert to a list of {@link String}
     * @return a list of String inference inputs that do not contain any non-text inputs
     */
    public static List<String> toStringList(List<InferenceString> inferenceStrings) {
        return inferenceStrings.stream().map(InferenceString::textValue).toList();
    }

    /**
     * Converts a single {@link InferenceString} to a {@link String}.
     * <p>
     * <b>
     * This method should only be called in code paths that do not deal with multimodal inputs, i.e. code paths where all inputs are
     * guaranteed to be raw text, since it discards the {@link DataType} associated with
     * each input.
     *</b>
     * @param inferenceString The {@link InferenceString} to convert to a {@link String}
     * @return a String inference input
     */
    public static String textValue(InferenceString inferenceString) {
        assert inferenceString.isText() : "Non-text input returned from InferenceString.textValue";
        return inferenceString.value();
    }

    public static long estimateRamBytesUsed(int valueLength) {
        return SHALLOW_SIZE + ENUM_OVERHEAD + RamUsageEstimator.alignObjectSize(
            STRING_SHALLOW_SIZE + RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) Character.BYTES * valueLength
        );
    }

    @Override
    public long ramBytesUsed() {
        return estimateRamBytesUsed(value().length());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(EMBEDDING_AUDIO_VIDEO_PDF_INPUT_SUPPORT_ADDED) == false
            && (dataType.equals(DataType.AUDIO) || dataType.equals(DataType.VIDEO) || dataType.equals(DataType.PDF))) {
            throw new ElasticsearchStatusException(
                "Cannot send an inference request with audio, video or pdf inputs to an older node. "
                    + "Please wait until all nodes are upgraded before using audio, video or pdf inputs",
                RestStatus.BAD_REQUEST
            );
        }
        if (out.getTransportVersion().supports(HTML_INPUT_SUPPORT_ADDED) == false && dataType.equals(DataType.HTML)) {
            throw new ElasticsearchStatusException(
                "Cannot send an inference request with html inputs to an older node. "
                    + "Please wait until all nodes are upgraded before using html inputs",
                RestStatus.BAD_REQUEST
            );
        }
        if (out.getTransportVersion().supports(URL_INPUT_FORMAT_SUPPORT_ADDED) == false && dataFormat.equals(DataFormat.URL)) {
            throw new ElasticsearchStatusException(
                "Cannot send an inference request with URL format inputs to an older node. "
                    + "Please wait until all nodes are upgraded before using URL format inputs",
                RestStatus.BAD_REQUEST
            );
        }
        out.writeEnum(dataType);
        out.writeEnum(dataFormat);
        out.writeString(value);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(TYPE_FIELD, dataType);
        builder.field(FORMAT_FIELD, dataFormat);
        builder.field(VALUE_FIELD, value);
        builder.endObject();
        return builder;
    }
}
