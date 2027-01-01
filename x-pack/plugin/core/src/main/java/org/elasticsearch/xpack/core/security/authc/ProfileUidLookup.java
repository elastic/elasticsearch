/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.authc;

import org.elasticsearch.action.ActionListener;

/**
 * Finds the uid of the user profile behind an authentication, for security extensions that need to identify a user the way
 * user profiles do. It only reads: a user that has no activated profile has no uid, and none is created.
 */
@FunctionalInterface
public interface ProfileUidLookup {

    /**
     * A lookup that knows no profile.
     */
    ProfileUidLookup NONE = (authentication, listener) -> listener.onResponse(null);

    /**
     * Completes with the uid of the activated profile behind the authentication, or with {@code null} when the lookup found
     * that there is none.
     * <p>
     * Fails the listener when the lookup could not be carried out, for example because the profile index is unavailable. A
     * failure says nothing about whether a profile exists, so a caller must not handle it as a missing profile.
     */
    void lookup(Authentication authentication, ActionListener<String> listener);
}
