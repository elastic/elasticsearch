/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.ndjson;

import com.fasterxml.jackson.core.JsonParser;

/** A record that names one field twice in the same object: well-formed JSON the reader rejects as ambiguous. */
class NdJsonDuplicateFieldException extends NdJsonParseException {
    NdJsonDuplicateFieldException(JsonParser p, String fieldName) {
        super(p, "Duplicate field '" + fieldName + "'");
    }
}
