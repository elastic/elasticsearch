/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.tree.Node;

import static org.elasticsearch.common.logging.LoggerMessageFormat.format;

/**
 * The failure of a query that would fill more columns than {@code esql.query.max_fillnull_fields} allows. It marks the
 * {@link org.elasticsearch.xpack.esql.VerificationException} that carries it, so that the query can be counted as rejected where it
 * finally fails: a query that is analyzed again without its index filters is verified again, and counting in the verifier would count
 * it once for each attempt.
 */
public final class FillNullLimitFailure extends Failure {
    public FillNullLimitFailure(Node<?> node, String message, Object... args) {
        super(node, format(message, args));
    }
}
