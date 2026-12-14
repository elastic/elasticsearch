/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.apache.lucene.search.Query;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;
import org.elasticsearch.xpack.esql.expression.function.fulltext.RuntimeQueryString;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.highlight.HighlightSupport;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.RuntimeSearchExecutionContext;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

/**
 * A {@code QSTR} that filters the rows of a {@code NESTED_EXPAND} searches the text and keyword columns of the expansion, one row
 * at a time, instead of the documents of the index: its field names are those of the children. A filter that holds no expansion
 * below it searches its rows through their index as usual.
 * <p>
 * The columns that the query string names are found by building its Lucene query over every candidate column, so a wildcard,
 * a default field and a query without a field select the columns they mean in an index. A name that is none of the candidates
 * is an error: it is a parent field, which the rows no longer read from the index, or a child that is not text or keyword.
 */
public final class BindQueryStringToExpandedColumns extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        return plan.transformUp(Filter.class, filter -> bind(filter, context.analysisRegistry()));
    }

    private static LogicalPlan bind(Filter filter, AnalysisRegistry registry) {
        List<NestedExpand> expansions = new ArrayList<>();
        IndependentSubqueryJoin.forEachDownInMainScope(filter.child(), NestedExpand.class, expansions::add);
        if (expansions.isEmpty()) {
            return filter;
        }
        Set<QueryString> insideNestedAny = Collections.newSetFromMap(new IdentityHashMap<>());
        filter.condition().forEachDown(NestedPredicate.class, nested -> nested.forEachDown(QueryString.class, insideNestedAny::add));
        List<Attribute> candidates = candidates(filter, expansions);
        Expression condition = filter.condition()
            .transformUp(
                QueryString.class,
                queryString -> insideNestedAny.contains(queryString) || queryString.resolved() == false
                    ? queryString
                    : bind(queryString, candidates, registry)
            );
        return condition == filter.condition() ? filter : filter.with(condition);
    }

    private static List<Attribute> candidates(Filter filter, List<NestedExpand> expansions) {
        AttributeSet available = filter.child().outputSet();
        return expansions.stream()
            .flatMap(expansion -> expansion.expanded().stream())
            .filter(column -> column instanceof ReferenceAttribute)
            .filter(column -> column.dataType() == DataType.TEXT || column.dataType() == DataType.KEYWORD)
            .filter(available::contains)
            .toList();
    }

    private static Expression bind(QueryString queryString, List<Attribute> candidates, AnalysisRegistry registry) {
        if (candidates.isEmpty()) {
            throw error(queryString, "[QSTR] after NESTED_EXPAND needs a text or keyword child to search");
        }
        checkNamedAnalyzers(queryString, registry);
        Query query;
        try {
            query = RuntimeQueryString.toLuceneQuery(
                queryString,
                RuntimeQueryString.analyzersOf(candidates, name -> Lucene.KEYWORD_ANALYZER),
                name -> Lucene.KEYWORD_ANALYZER
            );
        } catch (RuntimeException e) {
            throw error(queryString, failureOf(e, candidates));
        }
        Set<String> searched = RuntimeQueryString.searchedFields(query);
        return RuntimeQueryString.of(queryString, candidates.stream().filter(column -> searched.contains(column.name())).toList());
    }

    /**
     * Which fields a query string names does not depend on analysis, except that a term analyzed to nothing names no field. The keyword
     * analyzer keeps a term for any text that another analyzer keeps one for, so the fields are found with it. That leaves the named
     * analyzers unchecked, so they are checked here when the registry is known.
     */
    private static void checkNamedAnalyzers(QueryString queryString, AnalysisRegistry registry) {
        if (registry == null) {
            return;
        }
        for (String name : HighlightSupport.analyzerNamesOf(queryString)) {
            try {
                PlannerUtils.resolveAnalyzer(name, registry);
            } catch (InvalidArgumentException e) {
                throw error(queryString, "[QSTR] cannot search the children after NESTED_EXPAND: " + e.getMessage());
            }
        }
    }

    private static String failureOf(RuntimeException failure, List<Attribute> candidates) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof RuntimeSearchExecutionContext.UnsearchableFieldException unsearchable) {
                return "[QSTR] cannot search ["
                    + unsearchable.field()
                    + "] after NESTED_EXPAND: it searches only the text and keyword children "
                    + candidates.stream().map(Attribute::name).toList();
            }
        }
        return "[QSTR] cannot search the children after NESTED_EXPAND: " + failure.getMessage();
    }

    private static VerificationException error(Expression expression, String message) {
        return new VerificationException(List.of(Failure.fail(expression, message)));
    }
}
