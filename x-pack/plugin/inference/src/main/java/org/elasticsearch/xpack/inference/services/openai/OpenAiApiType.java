/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai;

import java.util.Locale;

/**
 * The OpenAI API surface an endpoint sends chat requests to.
 * <p>
 * GPT-5.6 and GPT-6 models cannot call tools while reasoning on Chat Completions, and some models are only served
 * through the Responses API, so an endpoint can opt in to {@link #RESPONSES}. The names match the {@code api_type}
 * values used by the Elastic Inference Service gateway.
 */
public enum OpenAiApiType {
    /**
     * The Chat Completions API ({@code /v1/chat/completions}). The default.
     */
    CHAT,
    /**
     * The Responses API ({@code /v1/responses}).
     */
    RESPONSES;

    public static OpenAiApiType fromString(String name) {
        return valueOf(name.trim().toUpperCase(Locale.ROOT));
    }

    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }
}
