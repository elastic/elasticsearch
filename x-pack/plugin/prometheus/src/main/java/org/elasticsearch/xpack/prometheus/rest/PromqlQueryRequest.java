/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.prometheus.rest;

import org.elasticsearch.xpack.esql.action.PreparedEsqlQueryRequest;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.parser.EsqlParser;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.SettingsValidationContext;
import org.elasticsearch.xpack.prometheus.rest.PromqlQueryPlanBuilder.PromqlStatementResult;

import java.util.function.Supplier;

/**
 * Builds the Prometheus statement during ES|QL parsing, after the query action has authorized the caller.
 */
final class PromqlQueryRequest extends PreparedEsqlQueryRequest {
    private final Supplier<PromqlStatementResult> builder;
    private volatile PromqlStatementResult result;

    PromqlQueryRequest(Supplier<PromqlStatementResult> builder, String queryDescription) {
        super(false, null, queryDescription);
        this.builder = builder;
    }

    /** Returns the statement after ES|QL has parsed the request. */
    @Override
    public EsqlStatement statement() {
        return result().esqlStatement();
    }

    /** Returns the Prometheus result type after ES|QL has parsed the request. */
    String resultType() {
        return result().resultType();
    }

    private PromqlStatementResult result() {
        PromqlStatementResult parsed = result;
        if (parsed == null) {
            throw new IllegalStateException("the PromQL request isn't parsed yet");
        }
        return parsed;
    }

    @Override
    public EsqlStatement parse(EsqlParser parser, SettingsValidationContext settingsValidationCtx, InferenceSettings inferenceSettings) {
        PromqlStatementResult built = builder.get();
        QuerySettings.validate(built.esqlStatement(), settingsValidationCtx);
        result = built;
        return built.esqlStatement();
    }
}
