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
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.elasticsearch.inference.InferenceString.FORMAT_FIELD;
import static org.elasticsearch.inference.InferenceString.TYPE_FIELD;
import static org.elasticsearch.inference.InferenceString.VALUE_FIELD;
import static org.elasticsearch.inference.InferenceStringGroup.CONTENT_FIELD;
import static org.elasticsearch.inference.ModelConfigurations.TASK_SETTINGS;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;

/**
 * This class handles the parsing of inputs used by the {@link TaskType#DECISION} task type. The {@code "input"} field is the content to
 * make decisions about and is specified as a string, as a single object specifying the {@link DataType}, {@link DataFormat} and the
 * String value of the input, or as a "content" object holding one or more such objects. The {@code format} field is optional, and if
 * not specified will use the default {@link DataFormat} for the given {@link DataType}.
 * <br>
 * String input:
 * <pre>
 * "input": "I was charged twice for my order."</pre>
 * Object input:
 * <pre>
 * "input": {"type": "image", "format": "base64", "value": "data:image/png;base64,..."}</pre>
 * Content input, which has the same shape as a single input of the {@link TaskType#EMBEDDING} task type:
 * <pre>
 * "input": {
 *   "content": [
 *     {"type": "text", "value": "Is this receipt for the order below?"},
 *     {"type": "image", "value": "data:image/png;base64,..."},
 *     {"type": "text", "value": "Order 1234"}
 *   ]
 * }</pre>
 * The entries of a content input are the parts of <b>one</b> input, not a batch: every question is asked once about all the parts
 * together, in the order they were given, and there is one answer per question however many parts there are. A top-level array is
 * rejected, because for the other task types it means a batch of independent inputs and it is kept free to mean the same here.
 * <br>
 * The questions to answer are not part of the request itself. They are stored in the task settings of the inference endpoint and can be
 * replaced per request through the {@code task_settings} field (see {@link DecisionQuestions}):
 * <pre>
 * "task_settings": {
 *   "questions": {
 *     "is_urgent": {"type": "predicate", "instructions": "Does this need a response within the hour?"}
 *   }
 * }</pre>
 *
 * @param input        The {@link InferenceStringGroup} holding the parts of the single input to make decisions about
 * @param taskSettings The map of task settings specific to this request
 */
public record DecisionRequest(InferenceStringGroup input, Map<String, Object> taskSettings) implements Writeable, ToXContentFragment {

    public static final TransportVersion INFERENCE_API_DECISION_MULTI_PART_INPUT = TransportVersion.fromName(
        "inference_api_decision_multi_part_input"
    );

    public static final String INPUT_FIELD = "input";

    /**
     * The {@link DataType}s that can be used as decision inputs.
     */
    public static final Set<DataType> SUPPORTED_DECISION_DATA_TYPES = Collections.unmodifiableSet(
        EnumSet.of(DataType.TEXT, DataType.IMAGE)
    );

    /**
     * Parses the object forms of the input. A single parser handles both of them, because which one it is only becomes known once the
     * fields of the object have been read.
     */
    @SuppressWarnings("unchecked")
    private static final ConstructingObjectParser<InferenceStringGroup, Void> INPUT_OBJECT_PARSER = new ConstructingObjectParser<>(
        "decision_input",
        args -> fromInputObject((DataType) args[0], (DataFormat) args[1], (String) args[2], (List<InferenceString>) args[3])
    );

    @SuppressWarnings("unchecked")
    public static final ConstructingObjectParser<DecisionRequest, Void> PARSER = new ConstructingObjectParser<>(
        DecisionRequest.class.getSimpleName(),
        args -> new DecisionRequest((InferenceStringGroup) args[0], (Map<String, Object>) args[1])
    );

    static {
        INPUT_OBJECT_PARSER.declareString(optionalConstructorArg(), DataType::fromString, new ParseField(TYPE_FIELD));
        INPUT_OBJECT_PARSER.declareString(optionalConstructorArg(), DataFormat::fromString, new ParseField(FORMAT_FIELD));
        INPUT_OBJECT_PARSER.declareString(optionalConstructorArg(), new ParseField(VALUE_FIELD));
        INPUT_OBJECT_PARSER.declareObjectArray(
            optionalConstructorArg(),
            (parser, context) -> InferenceString.parseObject(parser),
            new ParseField(CONTENT_FIELD)
        );

        PARSER.declareField(
            constructorArg(),
            (parser, context) -> parseInput(parser),
            new ParseField(INPUT_FIELD),
            ObjectParser.ValueType.OBJECT_OR_STRING
        );
        PARSER.declareField(
            optionalConstructorArg(),
            (parser, context) -> parser.mapOrdered(),
            new ParseField(TASK_SETTINGS),
            ObjectParser.ValueType.OBJECT
        );
    }

    public static DecisionRequest of(String input) {
        return new DecisionRequest(new InferenceStringGroup(input), null);
    }

    /**
     * @throws IllegalArgumentException if any part of the input has a {@link DataType} outside {@link #SUPPORTED_DECISION_DATA_TYPES}
     */
    public DecisionRequest(InferenceStringGroup input, @Nullable Map<String, Object> taskSettings) {
        this.input = Objects.requireNonNull(input);
        this.taskSettings = Objects.requireNonNullElseGet(taskSettings, HashMap::new);
        validateDataTypes(input.inferenceStrings());
    }

    public DecisionRequest(StreamInput in) throws IOException {
        this(readInput(in), in.readGenericMap());
    }

    private static InferenceStringGroup readInput(StreamInput in) throws IOException {
        if (in.getTransportVersion().supports(INFERENCE_API_DECISION_MULTI_PART_INPUT)) {
            return new InferenceStringGroup(in);
        }
        return new InferenceStringGroup(new InferenceString(in));
    }

    /**
     * Names the single input as {@code input} and a part of a multi-part input by its index, so that the message is the same for a single
     * input whichever form it was given in.
     */
    private static void validateDataTypes(List<InferenceString> parts) {
        for (int i = 0; i < parts.size(); i++) {
            var dataType = parts.get(i).dataType();
            if (SUPPORTED_DECISION_DATA_TYPES.contains(dataType) == false) {
                throw new IllegalArgumentException(
                    parts.size() == 1
                        ? Strings.format(
                            "Field [%s] contains unsupported [%s] value [%s]. Supported values are %s",
                            INPUT_FIELD,
                            TYPE_FIELD,
                            dataType,
                            SUPPORTED_DECISION_DATA_TYPES
                        )
                        : Strings.format(
                            "Field [%s.%s] contains unsupported [%s] value [%s] at index [%d]. Supported values are %s",
                            INPUT_FIELD,
                            CONTENT_FIELD,
                            TYPE_FIELD,
                            dataType,
                            i,
                            SUPPORTED_DECISION_DATA_TYPES
                        )
                );
            }
        }
    }

    private static InferenceStringGroup parseInput(XContentParser parser) throws IOException {
        var token = parser.currentToken();
        if (token == XContentParser.Token.VALUE_STRING) {
            return new InferenceStringGroup(parser.text());
        } else if (token == XContentParser.Token.START_OBJECT) {
            return INPUT_OBJECT_PARSER.parse(parser, null);
        }
        throw new XContentParseException(Strings.format("Unsupported token [%s] for field [%s]", token, INPUT_FIELD));
    }

    private static InferenceStringGroup fromInputObject(
        @Nullable DataType type,
        @Nullable DataFormat format,
        @Nullable String value,
        @Nullable List<InferenceString> content
    ) {
        if (content == null) {
            if (type == null || value == null) {
                throw new IllegalArgumentException(
                    Strings.format(
                        "Field [%s] must be a string, an object with [%s] and [%s], or an object with [%s]",
                        INPUT_FIELD,
                        TYPE_FIELD,
                        VALUE_FIELD,
                        CONTENT_FIELD
                    )
                );
            }
            return toGroup(List.of(new InferenceString(type, format, value)));
        }
        if (type != null || format != null || value != null) {
            throw new IllegalArgumentException(
                Strings.format(
                    "Field [%s.%s] cannot be combined with [%s], [%s] or [%s]",
                    INPUT_FIELD,
                    CONTENT_FIELD,
                    TYPE_FIELD,
                    FORMAT_FIELD,
                    VALUE_FIELD
                )
            );
        }
        if (content.isEmpty()) {
            throw new IllegalArgumentException(Strings.format("Field [%s.%s] cannot be an empty array", INPUT_FIELD, CONTENT_FIELD));
        }
        return toGroup(content);
    }

    /**
     * Checks the data types before the {@link InferenceStringGroup} is created, as the group reports the data types that it does not
     * support itself as unsupported embedding inputs.
     */
    private static InferenceStringGroup toGroup(List<InferenceString> parts) {
        validateDataTypes(parts);
        return new InferenceStringGroup(parts);
    }

    /**
     * @throws ElasticsearchStatusException if the input has several parts and the receiving node only understands a single one
     */
    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(INFERENCE_API_DECISION_MULTI_PART_INPUT)) {
            input.writeTo(out);
        } else if (input.containsMultipleInferenceStrings()) {
            throw new ElasticsearchStatusException(
                "Cannot send a decision request whose input has multiple content entries to an older node. "
                    + "Please wait until all nodes are upgraded before using multiple content entries",
                RestStatus.BAD_REQUEST
            );
        } else {
            input.value().writeTo(out);
        }
        out.writeGenericMap(taskSettings);
    }

    /**
     * Writes a single part as it was written before inputs could have several parts.
     */
    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        if (input.containsMultipleInferenceStrings()) {
            builder.field(INPUT_FIELD, input);
        } else {
            builder.field(INPUT_FIELD, input.value());
        }
        if (taskSettings.isEmpty() == false) {
            builder.field(TASK_SETTINGS, taskSettings);
        }
        return builder;
    }
}
