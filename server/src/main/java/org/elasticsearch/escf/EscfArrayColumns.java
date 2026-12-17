/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.TransportVersion;

/**
 * Which array children a writer may use. All nodes that might read a batch, including when replaying a translog,
 * must understand its child kinds. A writer without cluster version information uses {@link #LEGACY}.
 */
public record EscfArrayColumns(boolean floats, boolean booleans) {
    /** Float vectors are widened to DOUBLE for older readers. */
    public static final TransportVersion ESCF_FLOAT_ARRAY_COLUMN = TransportVersion.fromName("escf_float_array_column");
    /** Older readers expect boolean arrays as inline values in UNION columns. */
    public static final TransportVersion ESCF_BOOLEAN_ARRAY_COLUMN = TransportVersion.fromName("escf_boolean_array_column");

    public static final EscfArrayColumns LEGACY = new EscfArrayColumns(false, false);

    /** Use the cluster minimum, since a batch may be sent to any primary or replica. */
    public static EscfArrayColumns supportedBy(TransportVersion minVersion) {
        return new EscfArrayColumns(minVersion.supports(ESCF_FLOAT_ARRAY_COLUMN), minVersion.supports(ESCF_BOOLEAN_ARRAY_COLUMN));
    }
}
