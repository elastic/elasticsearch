/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.compute.expression.ConstantEvaluators;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.AnalyzedTextExpression;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.highlight.HighlightSupport;
import org.elasticsearch.xpack.esql.planner.HighlightQueryBuilders;
import org.elasticsearch.xpack.esql.planner.RuntimeSearchExecutionContext;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * A {@link QueryString} over the text and keyword columns of a {@code NESTED_EXPAND}, searched one row at a time. The rows
 * hold child values, not the documents of an index, so there is no Lucene query to push: each row is indexed on its own
 * with a field per column, and the query string runs against that. {@link #columns()} are the columns the query string
 * names, which {@code NESTED_EXPAND} keeps and which keep the search above the expansion.
 */
public final class RuntimeQueryString extends FullTextFunction {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "RuntimeQStr",
        RuntimeQueryString::readFrom
    );

    private final Configuration configuration;
    @Nullable
    private final Expression options;
    private final List<Attribute> columns;

    public RuntimeQueryString(
        Source source,
        Expression query,
        @Nullable Expression options,
        List<Attribute> columns,
        Configuration configuration
    ) {
        super(source, query, children(query, options, columns), null);
        this.configuration = configuration;
        this.options = options;
        this.columns = List.copyOf(columns);
    }

    /** The per-row form of {@code queryString}, searching {@code columns}. */
    public static RuntimeQueryString of(QueryString queryString, List<Attribute> columns) {
        return new RuntimeQueryString(
            queryString.source(),
            queryString.query(),
            queryString.options(),
            columns,
            queryString.configuration()
        );
    }

    private static List<Expression> children(Expression query, @Nullable Expression options, List<Attribute> columns) {
        List<Expression> children = new ArrayList<>();
        children.add(query);
        if (options != null) {
            children.add(options);
        }
        children.addAll(columns);
        return children;
    }

    private static RuntimeQueryString readFrom(StreamInput in) throws IOException {
        Source source = Source.readFrom((PlanStreamInput) in);
        Expression query = in.readNamedWriteable(Expression.class);
        Expression options = in.readOptionalNamedWriteable(Expression.class);
        List<Attribute> columns = in.readNamedWriteableCollectionAsList(Attribute.class);
        return new RuntimeQueryString(source, query, options, columns, ((PlanStreamInput) in).configuration());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(query());
        out.writeOptionalNamedWriteable(options);
        out.writeNamedWriteableCollection(columns);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public String functionName() {
        return "QSTR";
    }

    @Nullable
    public Expression options() {
        return options;
    }

    public List<Attribute> columns() {
        return columns;
    }

    @Override
    public boolean isRuntimeSearch() {
        return true;
    }

    @Override
    public boolean supportsRuntimeSearch() {
        return true;
    }

    /** Only built from a {@link QueryString} that resolved. */
    @Override
    protected TypeResolution resolveParams() {
        return TypeResolution.TYPE_RESOLVED;
    }

    @Override
    public Translatable translatable(LucenePushdownPredicates pushdownPredicates) {
        return Translatable.NO;
    }

    @Override
    protected org.elasticsearch.xpack.esql.core.querydsl.query.Query translate(
        LucenePushdownPredicates pushdownPredicates,
        TranslatorHandler handler
    ) {
        throw new UnsupportedOperationException("[QSTR] over expanded columns is searched row by row, not pushed to Lucene");
    }

    @Override
    public Expression replaceQueryBuilder(QueryBuilder queryBuilder) {
        return this;
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        int columnsFrom = newChildren.size() - columns.size();
        List<Attribute> newColumns = new ArrayList<>();
        for (Expression column : newChildren.subList(columnsFrom, newChildren.size())) {
            newColumns.add((Attribute) column);
        }
        return new RuntimeQueryString(
            source(),
            newChildren.getFirst(),
            options == null ? null : newChildren.get(1),
            newColumns,
            configuration
        );
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, RuntimeQueryString::new, query(), options, columns, configuration);
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        Function<String, NamedAnalyzer> namedAnalyzers = name -> RuntimeSearch.resolveNamedAnalyzer(name, toEvaluator);
        Map<String, NamedAnalyzer> analyzers = analyzersOf(columns, namedAnalyzers);
        Query query = toLuceneQuery(queryString(), analyzers, namedAnalyzers);
        if (query instanceof MatchAllDocsQuery) {
            return ConstantEvaluators.CONSTANT_TRUE_FACTORY;
        }
        if (query instanceof MatchNoDocsQuery) {
            return ConstantEvaluators.CONSTANT_FALSE_FACTORY;
        }
        List<ExpressionEvaluator.Factory> columnEvaluators = new ArrayList<>(columns.size());
        for (Attribute column : columns) {
            columnEvaluators.add(toEvaluator.apply(column));
        }
        return new RuntimeQueryStringEvaluator.Factory(
            source(),
            List.copyOf(analyzers.keySet()),
            columnEvaluators,
            List.copyOf(analyzers.values()),
            query
        );
    }

    private QueryString queryString() {
        return new QueryString(source(), query(), options, configuration);
    }

    /**
     * The Lucene query that {@code queryString} means over {@code columnAnalyzers}, which names the fields it can search and the
     * analyzer of each. Naming any other field throws {@link RuntimeSearchExecutionContext.UnsearchableFieldException}.
     *
     * @param namedAnalyzers resolves the analyzers that the query string's own options name
     */
    public static Query toLuceneQuery(
        QueryString queryString,
        Map<String, NamedAnalyzer> columnAnalyzers,
        Function<String, NamedAnalyzer> namedAnalyzers
    ) {
        Map<String, NamedAnalyzer> optionAnalyzers = new LinkedHashMap<>();
        for (String name : HighlightSupport.analyzerNamesOf(queryString)) {
            optionAnalyzers.put(name, namedAnalyzers.apply(name));
        }
        QueryBuilder builder = TranslatorHandler.TRANSLATOR_HANDLER.asQuery(LucenePushdownPredicates.DEFAULT, queryString).toQueryBuilder();
        return HighlightQueryBuilders.toLuceneQuery(
            builder,
            RuntimeSearchExecutionContext.create(columnAnalyzers, optionAnalyzers, false, true)
        );
    }

    /**
     * The analyzer each column's values are indexed and searched with: the one a text column declares, the standard analyzer for a
     * text column that declares none, and the keyword analyzer for any other column. Values of one row form one document, so the
     * analyzers carry the position gap of an indexed text field.
     */
    public static Map<String, NamedAnalyzer> analyzersOf(
        List<? extends Expression> columns,
        Function<String, NamedAnalyzer> namedAnalyzers
    ) {
        Map<String, NamedAnalyzer> analyzers = new LinkedHashMap<>();
        for (Expression column : columns) {
            NamedAnalyzer analyzer;
            if (column.dataType() == DataType.TEXT) {
                String declared = AnalyzedTextExpression.valuesAnalyzerOf(column);
                analyzer = declared == null ? Lucene.STANDARD_ANALYZER : namedAnalyzers.apply(declared);
            } else {
                analyzer = Lucene.KEYWORD_ANALYZER;
            }
            analyzers.put(((Attribute) column).name(), new NamedAnalyzer(analyzer, TextFieldMapper.Defaults.POSITION_INCREMENT_GAP));
        }
        return analyzers;
    }

    /** The names of the fields {@code query} searches. */
    public static Set<String> searchedFields(Query query) {
        Set<String> fields = new LinkedHashSet<>();
        query.visit(new QueryVisitor() {
            @Override
            public boolean acceptField(String field) {
                fields.add(field);
                return true;
            }
        });
        return fields;
    }

    @Override
    public boolean equals(Object o) {
        if (super.equals(o) == false) {
            return false;
        }
        RuntimeQueryString other = (RuntimeQueryString) o;
        return Objects.equals(options, other.options)
            && columns.equals(other.columns)
            && Objects.equals(configuration, other.configuration);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), options, columns, configuration);
    }
}
