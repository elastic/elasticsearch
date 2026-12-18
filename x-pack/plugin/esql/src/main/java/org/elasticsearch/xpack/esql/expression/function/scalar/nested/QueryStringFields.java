/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.QueryStringQueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.querydsl.query.QueryStringQuery;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.Options;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;

/**
 * The fields a {@code QSTR} searches when it is run on the child documents of a nested field. {@code QSTR} names them in its query
 * string rather than as expressions, so they are read from there to hold them to the rule every field a search of child documents
 * reads is held to.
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
     * @param command the command that expands the child documents, named in the errors
     * @throws IllegalArgumentException when its query is not constant or is null, when it does not name each field it searches,
     *                                  which a term without a field, a field pattern or a {@code quote_field_suffix} leave to the
     *                                  index to decide, or when its query does not parse
     */
    public static Set<String> of(String command, QueryString queryString) {
        Expression query = queryString.query();
        if (query.foldable() == false) {
            throw new IllegalArgumentException(command + " requires a constant query in QSTR, found [" + query.sourceText() + "]");
        }
        Object value = query.fold(FoldContext.small());
        if (value == null) {
            throw new IllegalArgumentException("Query value cannot be null in [" + queryString.sourceText() + "]");
        }
        Set<String> fields = namesIn(command, queryString.source(), BytesRefs.toString(value), (MapExpression) queryString.options());
        if (fields.stream().anyMatch(field -> field.equals(UNNAMED) || Regex.isSimpleMatchPattern(field))) {
            throw new IllegalArgumentException(command + " requires QSTR to name each nested field it searches");
        }
        return fields;
    }

    /**
     * The names {@code query} resolves as fields, in sorted order, parsed as {@code query_string} parses it on a shard over a
     * context that records each field the query resolves. A term without a field is {@link #UNNAMED} unless the
     * {@code default_field} option names one.
     */
    private static Set<String> namesIn(String command, Source source, String query, @Nullable MapExpression options) {
        Map<String, Object> parsed = new HashMap<>();
        if (options != null) {
            Options.populateMap(options, parsed, source, SECOND, QueryString.ALLOWED_OPTIONS);
        }
        if (parsed.containsKey(QueryStringQueryBuilder.QUOTE_FIELD_SUFFIX_FIELD.getPreferredName())) {
            throw new IllegalArgumentException(
                command + " does not support [" + QueryStringQueryBuilder.QUOTE_FIELD_SUFFIX_FIELD.getPreferredName() + "] in QSTR"
            );
        }
        // The analyzers decide the terms of each field, not which fields it searches, and only a shard knows the ones they name.
        parsed.remove(QueryStringQueryBuilder.ANALYZER_FIELD.getPreferredName());
        parsed.remove(QueryStringQueryBuilder.QUOTE_ANALYZER_FIELD.getPreferredName());
        parsed.putIfAbsent(QueryStringQueryBuilder.DEFAULT_FIELD_FIELD.getPreferredName(), UNNAMED);
        Set<String> fields = new TreeSet<>();
        try {
            new QueryStringFieldRecorder(fields).toQuery(new QueryStringQuery(source, query, Map.of(), parsed).toQueryBuilder());
        } catch (QueryShardException | IllegalArgumentException e) {
            throw new IllegalArgumentException(command + " cannot read the fields of QSTR [" + query + "]: " + e.getMessage(), e);
        }
        return fields;
    }
}
