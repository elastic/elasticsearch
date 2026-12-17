/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.mapper.FieldNamesFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.xpack.esql.planner.RuntimeSearchExecutionContext;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * A context a query string is parsed over to read the fields it searches, as {@code query_string} resolves them on a shard. It has
 * no fixed fields: each exact name the query resolves becomes a keyword-analyzed text field, and each name, field patterns
 * included, is added to the recorded set. A pattern matches no fields.
 */
final class QueryStringFieldRecorder extends RuntimeSearchExecutionContext {

    private final Map<String, MappedFieldType> fields;
    private final Set<String> recorded;

    QueryStringFieldRecorder(Set<String> recorded) {
        this(new HashMap<>(), recorded);
    }

    private QueryStringFieldRecorder(Map<String, MappedFieldType> fields, Set<String> recorded) {
        super(fields, keywordAnalyzers(), false);
        this.fields = fields;
        this.recorded = recorded;
    }

    private static IndexAnalyzers keywordAnalyzers() {
        return IndexAnalyzers.of(
            Map.of(Lucene.KEYWORD_ANALYZER.name(), Lucene.KEYWORD_ANALYZER, DEFAULT_ANALYZER_KEY, Lucene.KEYWORD_ANALYZER)
        );
    }

    @Override
    protected MappedFieldType fieldType(String name) {
        if (FieldNamesFieldMapper.NAME.equals(name)) {
            // A query string's _exists_ looks for this field before it resolves the field it names
            return FieldNamesFieldMapper.FieldNamesFieldType.get(true);
        }
        return super.fieldType(name);
    }

    @Override
    public Set<String> getMatchingFieldNames(String pattern) {
        recorded.add(pattern);
        if (Regex.isSimpleMatchPattern(pattern)) {
            return Set.of();
        }
        fields.computeIfAbsent(pattern, name -> textField(name, Lucene.KEYWORD_ANALYZER));
        return Set.of(pattern);
    }
}
