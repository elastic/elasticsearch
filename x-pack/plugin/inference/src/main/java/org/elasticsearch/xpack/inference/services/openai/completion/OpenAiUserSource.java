/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.completion;

import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.InferenceRequestMetadata;
import org.elasticsearch.xpack.core.inference.InferenceCaller;

import java.util.Locale;

/**
 * Where the {@code user} in an OpenAI chat completion request comes from, when it identifies the person who made the request.
 */
public enum OpenAiUserSource {
    /**
     * The username that Elasticsearch authenticated. For realms such as SAML and OIDC, this is the attribute mapped to the principal.
     */
    USERNAME,
    /**
     * The email address of the authenticated user. Not every realm provides one.
     */
    EMAIL,
    /**
     * The user profile id in the {@code X-Elastic-User-Id} header. The client supplies this and it is not verified.
     */
    PROFILE_ID;

    public static OpenAiUserSource fromString(String name) {
        return valueOf(name.trim().toUpperCase(Locale.ROOT));
    }

    /**
     * Reads the identifier from the context of the current request.
     * @return null if the request doesn't have this identifier
     */
    @Nullable
    public String resolve(ThreadContext threadContext) {
        if (this == PROFILE_ID) {
            return threadContext.getHeader(InferenceRequestMetadata.Field.USER_ID.httpHeader());
        }
        var caller = InferenceCaller.get(threadContext);
        if (caller == null) {
            return null;
        }
        return this == EMAIL ? caller.email() : caller.username();
    }

    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }
}
