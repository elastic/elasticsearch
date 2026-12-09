/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.inference.configuration;

/**
 * The authentication method a configuration field belongs to. Clients such as Kibana use it to only show the fields relevant to the
 * authentication method a user picked. Fields that are not tied to a specific method (e.g. model id) have no authentication method.
 */
public enum AuthenticationMethod {
    API_KEY("api_key"),
    OAUTH2("oauth2");

    private final String value;

    AuthenticationMethod(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return this.value;
    }

    public static AuthenticationMethod fromString(String method) {
        for (AuthenticationMethod authenticationMethod : AuthenticationMethod.values()) {
            if (authenticationMethod.value.equals(method)) {
                return authenticationMethod;
            }
        }
        throw new IllegalArgumentException("Unknown " + AuthenticationMethod.class.getSimpleName() + " [" + method + "].");
    }
}
