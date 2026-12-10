/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import java.util.Objects;

/**
 * How the sources merged into a schema disagree about one {@link SchemaField}.
 *
 * @param message the disagreement, in words a user can act on
 */
public record SchemaConflict(String message) {
    public SchemaConflict {
        Objects.requireNonNull(message, "message");
    }
}
