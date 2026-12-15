/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.queryparser.classic.ParseException;
import org.apache.lucene.queryparser.classic.QueryParser;
import org.apache.lucene.search.Query;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.index.query.QueryStringQueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.expression.Foldables;
import org.elasticsearch.xpack.esql.expression.function.Options;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;

/**
 * The fields a {@code QSTR} in a {@code NESTED_ANY} body searches. {@code QSTR} names them in its query string rather than as
 * expressions, so {@code NESTED_ANY} reads them from there to hold them to the rule it holds every field of its body to: each
 * must be a field of the nested objects it reads.
 */
public final class QueryStringFields {
    /** Stands in for the field of a term that names none, which a real field name cannot be. */
    private static final String UNNAMED = "";
    private static final String EXISTS = "_exists_";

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
        Object defaultField = options.get(QueryStringQueryBuilder.DEFAULT_FIELD_FIELD.getPreferredName());
        String query = Foldables.queryAsString(queryString.query(), queryString.sourceText());
        Set<String> fields = new TreeSet<>();
        FieldRecorder parser = new FieldRecorder(defaultField == null ? UNNAMED : defaultField.toString(), fields);
        try {
            parser.parse(query);
        } catch (ParseException e) {
            throw new IllegalArgumentException("NESTED_ANY cannot read the fields of QSTR [" + query + "]: " + e.getMessage(), e);
        }
        if (fields.stream().anyMatch(field -> field.equals(UNNAMED) || Regex.isSimpleMatchPattern(field))) {
            throw new IllegalArgumentException("NESTED_ANY requires QSTR to name each nested field it searches");
        }
        return fields;
    }

    /**
     * Parses a query string with the syntax of {@code query_string} and records the field of each term instead of building it.
     * {@code _exists_:field} searches the field it names.
     */
    private static final class FieldRecorder extends QueryParser {
        private final Set<String> fields;

        FieldRecorder(String defaultField, Set<String> fields) {
            super(defaultField, new KeywordAnalyzer());
            this.fields = fields;
            setAllowLeadingWildcard(true);
        }

        private Query record(String field) {
            fields.add(field);
            return Queries.ALL_DOCS_INSTANCE;
        }

        @Override
        protected Query getFieldQuery(String field, String queryText, boolean quoted) {
            return record(EXISTS.equals(field) ? queryText : field);
        }

        @Override
        protected Query getFieldQuery(String field, String queryText, int slop) {
            return record(EXISTS.equals(field) ? queryText : field);
        }

        @Override
        protected Query getRangeQuery(String field, String part1, String part2, boolean startInclusive, boolean endInclusive) {
            return record(field);
        }

        @Override
        protected Query getPrefixQuery(String field, String termStr) {
            return record(EXISTS.equals(field) ? termStr + "*" : field);
        }

        @Override
        protected Query getWildcardQuery(String field, String termStr) {
            return record(EXISTS.equals(field) ? termStr : field);
        }

        @Override
        protected Query getFuzzyQuery(String field, String termStr, float minSimilarity) {
            return record(field);
        }

        @Override
        protected Query getRegexpQuery(String field, String termStr) {
            return record(field);
        }
    }
}
