/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.completion.Content;
import org.elasticsearch.inference.completion.ContentObject;
import org.elasticsearch.inference.completion.ContentObjects;
import org.elasticsearch.inference.completion.ContentString;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.List;

/**
 * What the request translators share: Responses field names, content part conversion and the error for a request that
 * can't be translated. The counterpart of {@link OpenAiResponsesOutput} on the request side.
 */
final class OpenAiResponsesInput {

    private OpenAiResponsesInput() {}

    static final String MODEL_FIELD = "model";
    static final String INPUT_FIELD = "input";
    static final String STREAM_FIELD = "stream";
    static final String STORE_FIELD = "store";
    static final String INCLUDE_FIELD = "include";
    static final String ENCRYPTED_REASONING_INCLUDE = "reasoning.encrypted_content";
    static final String MAX_OUTPUT_TOKENS_FIELD = "max_output_tokens";
    static final String TEMPERATURE_FIELD = "temperature";
    static final String TOP_P_FIELD = "top_p";
    static final String TOOLS_FIELD = "tools";
    static final String TOOL_CHOICE_FIELD = "tool_choice";
    static final String REASONING_FIELD = "reasoning";
    static final String EFFORT_FIELD = "effort";
    static final String SUMMARY_FIELD = "summary";
    static final String USER_FIELD = "user";
    static final String NONE_EFFORT = "none";

    static final String TYPE_FIELD = "type";
    static final String ROLE_FIELD = "role";
    static final String CONTENT_FIELD = "content";
    static final String TEXT_FIELD = "text";
    static final String ID_FIELD = "id";
    static final String NAME_FIELD = "name";
    static final String CALL_ID_FIELD = "call_id";
    static final String ARGUMENTS_FIELD = "arguments";
    static final String OUTPUT_FIELD = "output";
    static final String PHASE_FIELD = "phase";
    static final String ENCRYPTED_CONTENT_FIELD = "encrypted_content";

    static final String MESSAGE_TYPE = "message";
    static final String FUNCTION_TYPE = "function";
    static final String FUNCTION_CALL_TYPE = "function_call";
    static final String FUNCTION_CALL_OUTPUT_TYPE = "function_call_output";
    static final String REASONING_TYPE = "reasoning";
    static final String INPUT_TEXT_TYPE = "input_text";
    static final String INPUT_IMAGE_TYPE = "input_image";
    static final String INPUT_FILE_TYPE = "input_file";
    static final String OUTPUT_TEXT_TYPE = "output_text";
    static final String SUMMARY_TEXT_TYPE = "summary_text";
    static final String REASONING_TEXT_TYPE = "reasoning_text";

    static final String SYSTEM_ROLE = "system";
    static final String DEVELOPER_ROLE = "developer";
    static final String USER_ROLE = "user";
    static final String ASSISTANT_ROLE = "assistant";
    static final String TOOL_ROLE = "tool";

    static final String COMMENTARY_PHASE = "commentary";
    static final String FINAL_ANSWER_PHASE = "final_answer";

    static List<ContentObject> contentParts(@Nullable Content content) {
        return switch (content) {
            case null -> List.of();
            case ContentString string -> List.of(new ContentObject.ContentObjectText(string.content()));
            case ContentObjects objects -> objects.contentObjects();
        };
    }

    /**
     * Converts a content part:
     * <ul>
     *   <li>Text becomes {@code input_text}. Empty text is rejected.</li>
     *   <li>An image becomes {@code input_image} with its url, and detail {@code auto} when unset.</li>
     *   <li>A file becomes {@code input_file} with whichever of its data, id and name are set.</li>
     *   <li>System and developer messages take text only.</li>
     * </ul>
     */
    static void inputContent(XContentBuilder builder, ContentObject part, String role) throws IOException {
        switch (part) {
            case ContentObject.ContentObjectText text -> {
                if (Strings.isNullOrEmpty(text.text())) {
                    throw badRequest(Strings.format("[%s] message text content must not be empty", role));
                }
                builder.startObject().field(TYPE_FIELD, INPUT_TEXT_TYPE).field(TEXT_FIELD, text.text()).endObject();
            }
            case ContentObject.ContentObjectImage image -> {
                if (SYSTEM_ROLE.equals(role) || DEVELOPER_ROLE.equals(role)) {
                    throw badRequest(Strings.format("[%s] messages only support text content", role));
                }
                builder.startObject();
                builder.field(TYPE_FIELD, INPUT_IMAGE_TYPE);
                builder.field("image_url", image.imageUrl().url());
                builder.field("detail", image.imageUrl().detail() == null ? "auto" : image.imageUrl().detail().toString());
                builder.endObject();
            }
            case ContentObject.ContentObjectFile file -> {
                if (SYSTEM_ROLE.equals(role) || DEVELOPER_ROLE.equals(role)) {
                    throw badRequest(Strings.format("[%s] messages only support text content", role));
                }
                var fields = file.fileFields();
                builder.startObject();
                builder.field(TYPE_FIELD, INPUT_FILE_TYPE);
                if (fields.fileData() != null) {
                    builder.field("file_data", fields.fileData());
                }
                if (fields.fileId() != null) {
                    builder.field("file_id", fields.fileId());
                }
                if (fields.filename() != null) {
                    builder.field("filename", fields.filename());
                }
                builder.endObject();
            }
        }
    }

    static ElasticsearchStatusException badRequest(String message) {
        return new ElasticsearchStatusException(message, RestStatus.BAD_REQUEST);
    }
}
