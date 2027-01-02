/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.ndjson;

import com.fasterxml.jackson.core.JsonParser;

/**
 * A record that is well-formed JSON but is not framed as exactly one record on its own line: it runs past a line
 * terminator, or other content follows it on the same line.
 */
class NdJsonFramingException extends NdJsonParseException {
    NdJsonFramingException(JsonParser p, String msg) {
        super(p, msg);
    }
}
