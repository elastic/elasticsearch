/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

/**
 * Indicates that the requested offset is not a valid position in the stored result of a stream, and cannot become valid later.
 * It is a permanent client error: unlike a transient failure, retrying the read at the same offset cannot succeed.
 */
public class StreamOffsetOutOfRangeException extends IllegalArgumentException {

    public StreamOffsetOutOfRangeException(String message) {
        super(message);
    }
}
