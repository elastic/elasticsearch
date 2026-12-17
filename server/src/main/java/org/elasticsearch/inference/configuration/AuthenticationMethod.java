/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.inference.configuration;

import java.util.Locale;

/**
 * The authentication method a configuration field belongs to. Clients such as Kibana use it to only show the fields relevant to the
 * authentication method a user picked. Fields that are not tied to a specific method (e.g. model id) have no authentication method.
 */
public enum AuthenticationMethod {
    API_KEY,
    OAUTH2,
    ENTRA_ID;

    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }

    public static AuthenticationMethod fromString(String method) {
        return valueOf(method.toUpperCase(Locale.ROOT));
    }
}
