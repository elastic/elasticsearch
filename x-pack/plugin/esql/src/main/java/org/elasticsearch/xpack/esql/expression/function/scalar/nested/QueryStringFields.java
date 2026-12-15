/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.QueryStringQueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.querydsl.query.QueryStringQuery;
import org.elasticsearch.xpack.esql.expression.Foldables;
import org.elasticsearch.xpack.esql.expression.function.Options;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;
import org.elasticsearch.xpack.esql.planner.RuntimeSearchExecutionContext;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;

/**
 * The fields a {@code QSTR} in a {@code NESTED_ANY} body searches. {@code QSTR} names them in its query string rather than as
 * expressions, so {@code NESTED_ANY} reads them from there to hold them to the rule it holds every field of its body to: each
 * must be a field of the nested objects it reads. The query string is parsed as {@code query_string} parses it on a shard, over a
 * context that records each field the query resolves.
 */
public final class QueryStringFields {
    /**
     * The field of a term that names none, unless {@code default_field} names one. A shard would search the fields of its
     * {@code index.query.default_field} setting instead.
     */
    private static final String UNNAMED = "";

    private QueryStringFields() {}

    /**
     * The fields {@code queryString} searches, in sorted order.
     *
     * @throws IllegalArgumentException when it does not name each field it searches, which a term without a field, a field pattern
     *                                  or a {@code quote_field_suffix} leave to the index to decide, or when its query does not parse
     */
    public static Set<String> of(QueryString queryString) {
        Map<String, Object> options = new HashMap<>();
        if (queryString.options() != null) {
            Options.populateMap((MapExpression) queryString.options(), options, queryString.source(), SECOND, QueryString.ALLOWED_OPTIONS);
        }
        if (options.containsKey(QueryStringQueryBuilder.QUOTE_FIELD_SUFFIX_FIELD.getPreferredName())) {
            throw new IllegalArgumentException(
                "NESTED_ANY does not support [" + QueryStringQueryBuilder.QUOTE_FIELD_SUFFIX_FIELD.getPreferredName() + "] in QSTR"
            );
        }
        // The analyzers decide the terms of each field, not which fields it searches, and only a shard knows the ones they name.
        options.remove(QueryStringQueryBuilder.ANALYZER_FIELD.getPreferredName());
        options.remove(QueryStringQueryBuilder.QUOTE_ANALYZER_FIELD.getPreferredName());
        options.putIfAbsent(QueryStringQueryBuilder.DEFAULT_FIELD_FIELD.getPreferredName(), UNNAMED);
        String query = Foldables.queryAsString(queryString.query(), queryString.sourceText());
        Set<String> fields = new TreeSet<>();
        try {
            RuntimeSearchExecutionContext.recordingFields(fields)
                .toQuery(new QueryStringQuery(queryString.source(), query, Map.of(), options).toQueryBuilder());
        } catch (QueryShardException | IllegalArgumentException e) {
            throw new IllegalArgumentException("NESTED_ANY cannot read the fields of QSTR [" + query + "]: " + e.getMessage(), e);
        }
        if (fields.stream().anyMatch(field -> field.equals(UNNAMED) || Regex.isSimpleMatchPattern(field))) {
            throw new IllegalArgumentException("NESTED_ANY requires QSTR to name each nested field it searches");
        }
        return fields;
    }
}
