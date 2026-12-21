/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.inference;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.core.security.SecurityContext;

/**
 * The authenticated user who made an inference request.
 * <p>
 * Inference requests run as the internal inference user, so the original authentication isn't available to the services. This is carried
 * on the request object while the user is switched, because the switch clears the thread context, and is then stored in the new context.
 * <p>
 * It is never serialized, and it is stored as a transient rather than a header, so it can't be set by a REST client.
 *
 * @param username the principal of the user, or of the API key's owner
 * @param email the email address, or null if the realm doesn't provide one
 */
public record InferenceCaller(String username, @Nullable String email) {

    static final String TRANSIENT_NAME = "_xpack_inference_caller";

    /**
     * Reads the authenticated user from the context of the original request.
     * @return null if there is no authenticated user, for example because security is disabled
     */
    @Nullable
    public static InferenceCaller fromAuthentication(ThreadContext threadContext) {
        var authentication = new SecurityContext(Settings.EMPTY, threadContext).getAuthentication();
        if (authentication == null) {
            return null;
        }
        var user = authentication.getEffectiveSubject().getUser();
        return new InferenceCaller(user.principal(), user.email());
    }

    /**
     * Reads the caller stored by {@link #store}.
     * @return null if the request did not come through the inference API
     */
    @Nullable
    public static InferenceCaller get(ThreadContext threadContext) {
        return threadContext.getTransient(TRANSIENT_NAME);
    }

    public void store(ThreadContext threadContext) {
        threadContext.putTransient(TRANSIENT_NAME, this);
    }
}
