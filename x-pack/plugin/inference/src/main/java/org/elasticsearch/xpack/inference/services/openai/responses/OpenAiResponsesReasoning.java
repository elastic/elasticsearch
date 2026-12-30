/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.completion.Reasoning;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;

import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.EFFORT_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.NONE_EFFORT;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.REASONING_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesInput.SUMMARY_FIELD;

/**
 * Converts unified reasoning config to the Responses {@code reasoning} object, as {@code reasoning.go} does in the EIS
 * Responses adapter, with one intended difference: ES sends only what the caller set. EIS also fills in a default effort
 * and summary and checks the effort against the model's capabilities, which come from its model catalog.
 */
final class OpenAiResponsesReasoning {

    private OpenAiResponsesReasoning() {}

    /**
     * Converts reasoning config:
     * <ul>
     *   <li>Reasoning is off when {@code enabled} is false or effort is {@code none}. Off is sent as effort {@code none},
     *   whatever effort was also sent.</li>
     *   <li>Otherwise the client's effort is sent as is, and nothing when unset.</li>
     *   <li>The summary follows {@link #reasoningSummary}.</li>
     *   <li>No {@code reasoning} object is sent when it would be empty.</li>
     * </ul>
     */
    static void reasoning(XContentBuilder builder, @Nullable Reasoning reasoning) throws IOException {
        if (reasoning == null) {
            return;
        }
        var off = Boolean.FALSE.equals(reasoning.enabled()) || reasoning.effort() == Reasoning.ReasoningEffort.NONE;
        String effort = off ? NONE_EFFORT : reasoning.effort() == null ? null : reasoning.effort().toString();
        String summary = reasoningSummary(reasoning, off);
        if (effort == null && summary == null) {
            return;
        }
        builder.startObject(REASONING_FIELD);
        if (effort != null) {
            builder.field(EFFORT_FIELD, effort);
        }
        if (summary != null) {
            builder.field(SUMMARY_FIELD, summary);
        }
        builder.endObject();
    }

    /**
     * The client's summary, when it asked for one. No summary is requested when reasoning is off or excluded, since it
     * would be discarded.
     */
    @Nullable
    private static String reasoningSummary(Reasoning reasoning, boolean off) {
        if (off || Boolean.TRUE.equals(reasoning.exclude()) || reasoning.summary() == null) {
            return null;
        }
        return reasoning.summary().toString();
    }
}
