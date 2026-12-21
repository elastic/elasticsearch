/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.TermToBytesRefAttribute;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.unit.Fuzziness;
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.ann.Fixed;
import org.elasticsearch.compute.ann.Position;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.expression.ConstantEvaluators;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.mapper.TokenStreamMatching;
import org.elasticsearch.index.query.Operator;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.ZeroTermsQueryOption;
import org.elasticsearch.index.query.support.QueryParsers;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.FunctionEsField;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.expression.Foldables;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.MapParam;
import org.elasticsearch.xpack.esql.expression.function.OptionalArgument;
import org.elasticsearch.xpack.esql.expression.function.Options;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;
import org.elasticsearch.xpack.esql.querydsl.query.MatchQuery;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static java.util.Map.entry;
import static org.elasticsearch.compute.ann.Fixed.Scope.THREAD_LOCAL;
import static org.elasticsearch.index.query.AbstractQueryBuilder.BOOST_FIELD;
import static org.elasticsearch.index.query.AbstractQueryBuilder.DEFAULT_BOOST;
import static org.elasticsearch.index.query.MatchQueryBuilder.ANALYZER_FIELD;
import static org.elasticsearch.index.query.MatchQueryBuilder.ESQL_SEMANTIC_MATCH_K;
import static org.elasticsearch.index.query.MatchQueryBuilder.FUZZY_REWRITE_FIELD;
import static org.elasticsearch.index.query.MatchQueryBuilder.FUZZY_TRANSPOSITIONS_FIELD;
import static org.elasticsearch.index.query.MatchQueryBuilder.GENERATE_SYNONYMS_PHRASE_QUERY;
import static org.elasticsearch.index.query.MatchQueryBuilder.LENIENT_FIELD;
import static org.elasticsearch.index.query.MatchQueryBuilder.MAX_EXPANSIONS_FIELD;
import static org.elasticsearch.index.query.MatchQueryBuilder.MINIMUM_SHOULD_MATCH_FIELD;
import static org.elasticsearch.index.query.MatchQueryBuilder.OPERATOR_FIELD;
import static org.elasticsearch.index.query.MatchQueryBuilder.PREFIX_LENGTH_FIELD;
import static org.elasticsearch.index.query.MatchQueryBuilder.ZERO_TERMS_QUERY_FIELD;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;
import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.FLOAT;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;
import static org.elasticsearch.xpack.esql.core.type.DataType.TEXT;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.VERSION;
import static org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison.formatIncompatibleTypesMessage;

/**
 * Full text function that performs a {@link org.elasticsearch.xpack.esql.querydsl.query.MatchQuery} .
 */
public class Match extends SingleFieldFullTextFunction implements OptionalArgument {

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(Expression.class, "Match", Match::readFrom);
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(Match.class)
        .ternary(Match::new)
        .capabilities(
            "runtime_filter",
            "unmapped_fields_pushdown_fix",
            "runtime_options",
            "runtime_analyzer",
            "runtime_score",
            "runtime_lenient_non_text",
            "runtime_anywhere",
            "fused_field_load_fix",
            "to_text_on_indexed_field_fix",
            "to_string_on_indexed_field_fix",
            "stats_where_analyzer_fix",
            "semantic_limit"
        )
        .name("match");
    public static final Set<DataType> FIELD_DATA_TYPES = Set.of(
        NULL,
        KEYWORD,
        TEXT,
        BOOLEAN,
        DATETIME,
        DATE_NANOS,
        DOUBLE,
        INTEGER,
        IP,
        LONG,
        UNSIGNED_LONG,
        VERSION
    );
    public static final Set<DataType> QUERY_DATA_TYPES = Set.of(
        KEYWORD,
        BOOLEAN,
        DATETIME,
        DATE_NANOS,
        DOUBLE,
        INTEGER,
        IP,
        LONG,
        UNSIGNED_LONG,
        VERSION
    );

    public static final Map<String, DataType> ALLOWED_OPTIONS = Map.ofEntries(
        entry(ANALYZER_FIELD.getPreferredName(), KEYWORD),
        entry(GENERATE_SYNONYMS_PHRASE_QUERY.getPreferredName(), BOOLEAN),
        entry(Fuzziness.FIELD.getPreferredName(), KEYWORD),
        entry(BOOST_FIELD.getPreferredName(), FLOAT),
        entry(FUZZY_TRANSPOSITIONS_FIELD.getPreferredName(), BOOLEAN),
        entry(FUZZY_REWRITE_FIELD.getPreferredName(), KEYWORD),
        entry(LENIENT_FIELD.getPreferredName(), BOOLEAN),
        entry(MAX_EXPANSIONS_FIELD.getPreferredName(), INTEGER),
        entry(MINIMUM_SHOULD_MATCH_FIELD.getPreferredName(), KEYWORD),
        entry(OPERATOR_FIELD.getPreferredName(), KEYWORD),
        entry(PREFIX_LENGTH_FIELD.getPreferredName(), INTEGER),
        entry(ZERO_TERMS_QUERY_FIELD.getPreferredName(), KEYWORD)
    );

    protected final Integer implicitK;

    @FunctionInfo(
        returnType = "boolean",
        appliesTo = {
            @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "9.0.0"),
            @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA, version = "9.1.0") },
        briefSummary = "Performs a match query on the specified field or expression.",
        description = """
            Use `MATCH` to perform a <<query-dsl-match-query,match query>> on the specified field or expression.
            Using `MATCH` is equivalent to using the `match` query in the Elasticsearch Query DSL.""",
        detailedDescription = """
            Match can be used on fields from the text family like <<text, text>> and <<semantic-text, semantic_text>>,
            as well as other field types like keyword, boolean, dates, and numeric types.
            When Match is used on a <<semantic-text, semantic_text>> field, it will perform a semantic query on the field.

            Match can use <<esql-function-named-params,function named parameters>> to specify additional options
            for the match query.
            All <<match-field-params,match query parameters>> are supported.

            For a simplified syntax, you can use the <<esql-match-operator,match operator>> `:` operator instead of `MATCH`.

            `MATCH` returns true if the provided query matches the row.

            **`MATCH` on expressions**

            {applies_to}`stack: preview =9.5, ga 9.6+` {applies_to}`serverless: ga`
            `MATCH` can also search expressions that are not backed by an index, such as
            computed columns produced by `EVAL`, `STATS`, or other commands.
            When the target is not an indexed field, the search evaluates by scanning
            values row by row, which may be slower on large datasets.
            Analyzers, options, and scoring work differently than on an indexed field.
            To learn more, refer to [runtime search](/reference/query-languages/esql/esql-runtime-search.md).

            :::{tip}
            Learn more about using [ES|QL for search use cases](docs-content://solutions/search/esql-for-search.md).
            :::
            """,
        examples = {
            @Example(file = "match-function", tag = "match-with-field"),
            @Example(file = "match-function", tag = "match-with-named-function-params") }
    )
    public Match(
        Source source,
        @Param(
            name = "field",
            type = { "keyword", "text", "boolean", "date", "date_nanos", "double", "integer", "ip", "long", "unsigned_long", "version" },
            description = "Field or expression that the query will target."
        ) Expression field,
        @Param(
            name = "query",
            type = { "keyword", "boolean", "date", "date_nanos", "double", "integer", "ip", "long", "unsigned_long", "version" },
            hint = @Param.Hint(kind = Param.Hint.Kind.CONSTANT),
            description = "Value to find in the provided field or expression."
        ) Expression matchQuery,
        @MapParam(
            name = "options",
            description = "(Optional) Match additional options as <<esql-function-named-params,function named parameters>>.",
            params = {
                @MapParam.MapParamEntry(
                    name = "analyzer",
                    type = "keyword",
                    valueHint = { "standard" },
                    description = "Analyzer used to convert the text in the query value into tokens. Defaults to the index-time analyzer"
                        + " mapped for the field. If no analyzer is mapped, the index’s default analyzer is used. For expressions not"
                        + " backed by an index, defaults to the values analyzer declared through `TO_TEXT` (`standard` when none is"
                        + " declared)."
                ),
                @MapParam.MapParamEntry(
                    name = "auto_generate_synonyms_phrase_query",
                    type = "boolean",
                    valueHint = { "true", "false" },
                    description = "If true, match phrase queries are automatically created for multi-term synonyms. Defaults to true."
                ),
                @MapParam.MapParamEntry(
                    name = "fuzziness",
                    type = "keyword",
                    valueHint = { "AUTO", "1", "2" },
                    description = "Maximum edit distance allowed for matching."
                ),
                @MapParam.MapParamEntry(
                    name = "boost",
                    type = "float",
                    valueHint = { "2.5" },
                    description = "Floating point number used to decrease or increase the relevance scores of the query. Defaults to 1.0."
                ),
                @MapParam.MapParamEntry(
                    name = "fuzzy_transpositions",
                    type = "boolean",
                    valueHint = { "true", "false" },
                    description = "If true, edits for fuzzy matching include transpositions of two adjacent characters (ab → ba). "
                        + "Defaults to true."
                ),
                @MapParam.MapParamEntry(
                    name = "fuzzy_rewrite",
                    type = "keyword",
                    valueHint = {
                        "constant_score_blended",
                        "constant_score",
                        "constant_score_boolean",
                        "top_terms_blended_freqs_N",
                        "top_terms_boost_N",
                        "top_terms_N" },
                    description = "Method used to rewrite the query. See the rewrite parameter for valid values and more information. "
                        + "If the fuzziness parameter is not 0, the match query uses a fuzzy_rewrite method of "
                        + "top_terms_blended_freqs_${max_expansions} by default."
                ),
                @MapParam.MapParamEntry(
                    name = "lenient",
                    type = "boolean",
                    valueHint = { "true", "false" },
                    description = "If false, format-based errors, such as a text query value for a numeric field, are returned. "
                        + "If true, such values do not match. Defaults to true."
                ),
                @MapParam.MapParamEntry(
                    name = "max_expansions",
                    type = "integer",
                    valueHint = { "50" },
                    description = "Maximum number of terms to which the query will expand. Defaults to 50."
                ),
                @MapParam.MapParamEntry(
                    name = "minimum_should_match",
                    type = "integer",
                    valueHint = { "2" },
                    description = "Minimum number of clauses that must match for a document to be returned."
                ),
                @MapParam.MapParamEntry(
                    name = "operator",
                    type = "keyword",
                    valueHint = { "AND", "OR" },
                    description = "Boolean logic used to interpret text in the query value. Defaults to OR."
                ),
                @MapParam.MapParamEntry(
                    name = "prefix_length",
                    type = "integer",
                    valueHint = { "1" },
                    description = "Number of beginning characters left unchanged for fuzzy matching. Defaults to 0."
                ),
                @MapParam.MapParamEntry(
                    name = "zero_terms_query",
                    type = "keyword",
                    valueHint = { "none", "all" },
                    description = "Indicates whether all documents or none are returned if the analyzer removes all tokens, such as "
                        + "when using a stop filter. Defaults to none."
                ) },
            optional = true
        ) Expression options
    ) {
        this(source, field, matchQuery, options, null);
    }

    public Match(Source source, Expression field, Expression matchQuery, Expression options, QueryBuilder queryBuilder) {
        this(source, field, matchQuery, options, queryBuilder, null);
    }

    public Match(Source source, Expression field, Expression matchQuery, Expression options, QueryBuilder queryBuilder, Integer implicitK) {
        super(
            source,
            field,
            matchQuery,
            options,
            options == null ? List.of(field, matchQuery) : List.of(field, matchQuery, options),
            queryBuilder
        );
        this.implicitK = implicitK;
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public Integer implicitK() {
        return implicitK;
    }

    private static Match readFrom(StreamInput in) throws IOException {
        Source source = Source.readFrom((PlanStreamInput) in);
        Expression field = in.readNamedWriteable(Expression.class);
        Expression query = in.readNamedWriteable(Expression.class);
        QueryBuilder queryBuilder = in.readOptionalNamedWriteable(QueryBuilder.class);
        Configuration configuration = ((PlanStreamInput) in).configuration();
        Expression options = in.getTransportVersion().supports(ESQL_OPTIONS_FOR_SEARCH_FUNCTIONS)
            ? in.readOptionalNamedWriteable(Expression.class)
            : null;

        Integer implicitK = in.getTransportVersion().supports(ESQL_SEMANTIC_MATCH_K) ? in.readOptionalVInt() : null;
        return new Match(source, field, query, options, queryBuilder, implicitK);
    }

    // This is not meant to be overriden by MatchOperator - MatchOperator should be serialized to Match
    @Override
    public final void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(field());
        out.writeNamedWriteable(query());
        out.writeOptionalNamedWriteable(queryBuilder());
        if (out.getTransportVersion().supports(ESQL_OPTIONS_FOR_SEARCH_FUNCTIONS)) {
            out.writeOptionalNamedWriteable(options());
        }
        if (out.getTransportVersion().supports(ESQL_SEMANTIC_MATCH_K)) {
            out.writeOptionalVInt(implicitK);
        }
    }

    @Override
    protected TypeResolution resolveParams() {
        return super.resolveParams().and(checkParamCompatibility());
    }

    private TypeResolution checkParamCompatibility() {
        DataType fieldType = field().dataType();
        DataType queryType = query().dataType();

        // Field and query types should match. If the query is a string, then it can match any field type.
        // If the field is null, it will be folded to null.
        if ((fieldType == queryType) || (queryType == KEYWORD) || fieldType == NULL) {
            return TypeResolution.TYPE_RESOLVED;
        }

        if (fieldType.isNumeric() && queryType.isNumeric()) {
            // When doing an unsigned long query, field must be an unsigned long
            if ((queryType == UNSIGNED_LONG && fieldType != UNSIGNED_LONG) == false) {
                return TypeResolution.TYPE_RESOLVED;
            }
        }

        return new TypeResolution(formatIncompatibleTypesMessage(fieldType, queryType, sourceText()));
    }

    @Override
    protected Set<DataType> getFieldDataTypes() {
        return FIELD_DATA_TYPES;
    }

    @Override
    protected Set<DataType> getQueryDataTypes() {
        return QUERY_DATA_TYPES;
    }

    @Override
    protected Map<String, DataType> getAllowedOptions() {
        return ALLOWED_OPTIONS;
    }

    private Map<String, Object> matchQueryOptions() throws InvalidArgumentException {
        if (options() == null) {
            return Map.of(LENIENT_FIELD.getPreferredName(), true);
        }

        Map<String, Object> matchOptions = new HashMap<>();
        // Match is lenient by default to avoid failing on incompatible types
        matchOptions.put(LENIENT_FIELD.getPreferredName(), true);

        Options.populateMap((MapExpression) options(), matchOptions, source(), SECOND, ALLOWED_OPTIONS);
        return matchOptions;
    }

    private boolean isLenient() {
        return Boolean.TRUE.equals(matchQueryOptions().get(LENIENT_FIELD.getPreferredName()));
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, Match::new, field(), query(), options(), queryBuilder(), implicitK);
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return copy(newChildren.get(0), newChildren.get(1), newChildren.size() > 2 ? newChildren.get(2) : null, queryBuilder(), implicitK);
    }

    @Override
    public Expression replaceQueryBuilder(QueryBuilder queryBuilder) {
        return copy(field(), query(), options(), queryBuilder, implicitK);
    }

    /** Sets the candidate count before coordinator rewrite for fields that could resolve to dense semantic text. */
    public Match withImplicitK(int k) {
        var attribute = fieldAsFieldAttribute();
        if (k <= 0
            || Objects.equals(k, implicitK)
            || attribute == null
            || attribute.dataType() != TEXT
            || isRuntimeSearch()
            || queryBuilder() != null) {
            return this;
        }
        return copy(field(), query(), options(), queryBuilder(), k);
    }

    protected Match copy(Expression field, Expression query, Expression options, QueryBuilder queryBuilder, Integer implicitK) {
        return new Match(source(), field, query, options, queryBuilder, implicitK);
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && Objects.equals(implicitK, ((Match) obj).implicitK);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), implicitK);
    }

    @Override
    protected Query translate(LucenePushdownPredicates pushdownPredicates, TranslatorHandler handler) {
        var fieldAttribute = fieldAsFieldAttribute();
        Check.notNull(fieldAttribute, "Match must have a field attribute as the first argument");
        return matchQuery(getNameFromFieldAttribute(fieldAttribute), implicitK);
    }

    /**
     * Builds the same query as {@link #translate}, but uses {@code fieldName} directly instead of the mapped field name.
     * HIGHLIGHT needs this because its per-row MemoryIndex uses ON column names and must not invoke mapped behavior such
     * as {@code semantic_text} inference.
     */
    public QueryBuilder asLexicalQueryBuilder(String fieldName) {
        return matchQuery(fieldName, null).toQueryBuilder();
    }

    private MatchQuery matchQuery(String fieldName, Integer semanticK) {
        // Make query lenient so mixed field types can be queried when a field type is incompatible with the value provided
        return new MatchQuery(source(), fieldName, queryAsObject(), matchQueryOptions(), semanticK);
    }

    @Override
    public boolean isRuntimeSearch() {
        FieldAttribute fieldAttribute = fieldAsFieldAttribute();
        if (fieldAttribute == null) {
            // This *isn't* a field in the index OR a pushed block loader
            return true;
        }

        if (fieldAttribute.isPotentiallyUnmapped()) {
            // A potentially unmapped field cannot be pushed down: the Lucene query would silently miss the rows of the
            // indices where the field is unmapped, so it is matched at runtime instead.
            return true;
        }

        if (fieldAttribute.field() instanceof FunctionEsField) {
            // This is a pushed block loader, e.g. FIELD_EXTRACT(flattened, "constant") or MV_MIN(field). There is no
            // indexed Lucene field behind it, so the match must run at runtime.
            return true;
        }
        return false;
    }

    @Override
    public Translatable translatable(LucenePushdownPredicates pushdownPredicates) {
        FieldAttribute fieldAttribute = fieldAsFieldAttribute();

        if (fieldAttribute == null) {
            return Translatable.NO;
        }

        if (fieldAttribute.isPotentiallyUnmapped()) {
            return Translatable.NO;
        }

        return super.translatable(pushdownPredicates);
    }

    @Override
    protected void fieldVerifier(
        LogicalPlan plan,
        FullTextFunction function,
        Expression field,
        @Nullable AnalysisRegistry analysisRegistry,
        Failures failures
    ) {
        super.fieldVerifier(plan, function, field, analysisRegistry, failures);
        if (isRuntimeSearch() == false) {
            return;
        }

        // The query value can only be converted to the field's runtime type once it has been folded down to a
        // Literal; if it hasn't yet (e.g. pre-optimization), this check is skipped here and retried once
        // postOptimizationPlanVerification runs.
        if (query() instanceof Literal) {
            try {
                verifyRuntimeQueryValue();
            } catch (InvalidArgumentException | IllegalArgumentException e) {
                if (isLenient() == false) {
                    failures.add(
                        Failure.fail(
                            query(),
                            "[MATCH] query value [{}] does not match the type ([{}]) of non-index-mapped field [{}]",
                            query().sourceText(),
                            field.dataType().typeName(),
                            field.sourceText()
                        )
                    );
                }
            }
        }

        if (options() != null) {
            if (field().dataType() == TEXT) {
                verifyRuntimeOptions(function, field, analysisRegistry, failures);
            } else {
                verifyRuntimeNonTextOptions(field, failures);
            }
        }
    }

    /**
     * Validates the options for a runtime-search {@code match} on a {@code text} field. Checks that the
     * {@code analyzer} option (if present) names a registered analyzer and that the options produce a valid
     * {@code MatchQueryBuilder}.
     */
    private void verifyRuntimeOptions(
        FullTextFunction function,
        Expression field,
        @Nullable AnalysisRegistry analysisRegistry,
        Failures failures
    ) {
        Map<String, Object> opts = matchQueryOptions();
        // The registry is only available in the post-analysis pass; analyzer names cannot change during
        // optimization, so the post-optimization call with a null registry will skip this check.
        if (analysisRegistry != null && opts.containsKey(ANALYZER_FIELD.getPreferredName())) {
            try {
                PlannerUtils.resolveAnalyzer(BytesRefs.toString(opts.get(ANALYZER_FIELD.getPreferredName())), analysisRegistry);
            } catch (InvalidArgumentException e) {
                failures.add(Failure.fail(function, "{}", e.getMessage()));
                return;
            }
        }
        if (query() instanceof Literal) {
            // Validate that the options produce a valid MatchQueryBuilder at plan-verification time rather than at execution time.
            try {
                validateRuntimeOptions(opts);
            } catch (IllegalArgumentException | ElasticsearchException e) {
                // A bad zero_terms_query throws ElasticsearchException, the other options IllegalArgumentException
                failures.add(
                    Failure.fail(
                        function,
                        "[MATCH] function failed to build query for non-index-mapped field [{}]: {}",
                        field.sourceText(),
                        e.getMessage()
                    )
                );
            }
        }
    }

    /**
     * Rejects every option except {@code lenient} on a non-{@code text} runtime match.
     */
    private void verifyRuntimeNonTextOptions(Expression field, Failures failures) {
        for (String option : matchQueryOptions().keySet()) {
            if (option.equals(LENIENT_FIELD.getPreferredName()) == false) {
                failures.add(
                    Failure.fail(
                        field,
                        "[{}] option is not supported for [MATCH] on non-index-mapped, non-TEXT field [{}]",
                        option,
                        field.sourceText()
                    )
                );
            }
        }
    }

    /**
     * Verifies that the (foldable) query value can be converted to the runtime field's type, throwing if not.
     * Only used for {@link #isRuntimeSearch()}. The converted value itself is discarded here; it's recomputed
     * (cheaply, since the query value is a constant) by {@link #queryAsRuntimeSearchValue} when building the evaluator.
     */
    private void verifyRuntimeQueryValue() {
        if (field.dataType() == TEXT || field.dataType() == NULL) {
            return;
        }
        queryAsRuntimeSearchValue(field.dataType(), query().dataType(), Foldables.queryAsObject(query(), sourceText()));
    }

    /**
     * Throws on an invalid option value of a runtime match. Builds the query, which checks most values, and also
     * parses {@code fuzzy_rewrite}: the builder only stores it, and the token-stream path never builds the Lucene query.
     */
    private void validateRuntimeOptions(Map<String, Object> opts) {
        new MatchQuery(source(), RuntimeSearch.CONTENT_FIELD, queryAsObject(), opts).toQueryBuilder();
        Object fuzzyRewrite = opts.get(FUZZY_REWRITE_FIELD.getPreferredName());
        if (fuzzyRewrite != null) {
            QueryParsers.parseRewriteMethod(BytesRefs.toString(fuzzyRewrite), null, LoggingDeprecationHandler.INSTANCE);
        }
    }

    /**
     * Whether a runtime {@code match} on a {@code text} expression uses the token-stream path
     * ({@link TokenStreamMatching.AnyTerm}) instead of the Lucene-query path, which builds a {@code MemoryIndex} per row.
     * <p>
     * True without options, or when every option is redundant (see {@link #isRedundantOption}) and the query terms
     * do not overlap (see {@link #queryTermsDoNotOverlap}).
     * For instance {@code {"operator": "OR"}} costs the same as no options. Any other operator option keeps the Lucene-query path.
     * <p>
     * Throws on an invalid option value before routing, so both paths reject the same queries.
     */
    private boolean matchesWithTokenStream(ToEvaluator toEvaluator) {
        if (options() == null) {
            return true;
        }
        Map<String, Object> opts = matchQueryOptions();
        // Fails on an invalid option value, as the Lucene-query path does, so the rules below only see valid values.
        validateRuntimeOptions(opts);
        boolean fuzzy = opts.containsKey(Fuzziness.FIELD.getPreferredName());
        String valuesAnalyzerName = valuesAnalyzerName();
        for (Map.Entry<String, Object> option : opts.entrySet()) {
            if (isRedundantOption(option.getKey(), option.getValue(), fuzzy, valuesAnalyzerName) == false) {
                return false;
            }
        }
        return queryTermsDoNotOverlap(toEvaluator);
    }

    /** Evaluates whether one option's value is redundant for the token-stream path. */
    @FunctionalInterface
    private interface RedundancyRule {
        /**
         * @param value the option's value, as {@link Options#populateMap} converted it
         * @param fuzzy whether the {@code fuzziness} option is set. Relevant only for fuzziness-based options.
         * @param valuesAnalyzerName the values analyzer declared for the field, or {@code null} for the standard analyzer
         */
        boolean test(Object value, boolean fuzzy, @Nullable String valuesAnalyzerName);
    }

    /** Fuzzy-only options change nothing unless {@code fuzziness} is set. */
    private static final RedundancyRule INERT_WITHOUT_FUZZINESS = (value, fuzzy, valuesAnalyzerName) -> fuzzy == false;

    /**
     * This option only matters when the query analyzes into a token graph. Any value can be considered redundant, but only
     * together with {@link #queryTermsDoNotOverlap}.
     */
    private static final RedundancyRule INERT_WITHOUT_OVERLAPPING_TERMS = (value, fuzzy, valuesAnalyzerName) -> true;

    /**
     * One rule per option the token-stream path can ignore. That path matches any query term (OR), scores each matched
     * term 1.0, matches nothing for a query without terms and analyzes both sides with the values analyzer. An option
     * is redundant when its value asks for exactly that. An option with no rule, or a value that is not redundant,
     * keeps the Lucene-query path. The values are hard-coded here, not read from
     * {@code MatchQueryBuilder}; a unit test checks they equal its defaults.
     * <p>
     * {@code fuzziness} and {@code minimum_should_match} have no rule: they change what is matched.
     * <p>
     * The {@code analyzer} is compared by name, not by behavior: an {@code Analyzer} has no {@code equals}, the
     * registry ({@code AnalysisRegistry#getAnalyzer(String)}) returns no stable instances and does not expose
     * {@code sharingKey}, and analyzers defined in index settings are not available to runtime search. A differently
     * named analyzer that behaves like the values analyzer keeps the Lucene-query path: a missed optimization, never
     * a wrong result.
     */
    private static final Map<String, RedundancyRule> REDUNDANCY_RULES = Map.ofEntries(
        entry(
            OPERATOR_FIELD.getPreferredName(),
            (value, fuzzy, analyzer) -> Operator.OR.name().equalsIgnoreCase(BytesRefs.toString(value))
        ),
        entry(
            ZERO_TERMS_QUERY_FIELD.getPreferredName(),
            (value, fuzzy, analyzer) -> ZeroTermsQueryOption.NONE.name().equalsIgnoreCase(BytesRefs.toString(value))
        ),
        entry(BOOST_FIELD.getPreferredName(), (value, fuzzy, analyzer) -> value instanceof Float boost && boost == DEFAULT_BOOST),
        entry(LENIENT_FIELD.getPreferredName(), (value, fuzzy, analyzer) -> Boolean.TRUE.equals(value)),
        entry(
            ANALYZER_FIELD.getPreferredName(),
            (value, fuzzy, analyzer) -> Objects.equals(BytesRefs.toString(value), analyzer == null ? "standard" : analyzer)
        ),
        entry(GENERATE_SYNONYMS_PHRASE_QUERY.getPreferredName(), INERT_WITHOUT_OVERLAPPING_TERMS),
        entry(PREFIX_LENGTH_FIELD.getPreferredName(), INERT_WITHOUT_FUZZINESS),
        entry(MAX_EXPANSIONS_FIELD.getPreferredName(), INERT_WITHOUT_FUZZINESS),
        entry(FUZZY_TRANSPOSITIONS_FIELD.getPreferredName(), INERT_WITHOUT_FUZZINESS),
        entry(FUZZY_REWRITE_FIELD.getPreferredName(), INERT_WITHOUT_FUZZINESS)
    );

    /**
     * Whether setting {@code option} to {@code value} is redundant for the token-stream path, see
     * {@link #REDUNDANCY_RULES}. An option without a rule is never redundant. The value is already validated
     * (see {@link #matchesWithTokenStream}), so a rule never sees an invalid value.
     *
     * @param fuzzy whether the {@code fuzziness} option is set; the fuzzy-only options do nothing without it
     * @param valuesAnalyzerName the values analyzer declared for the field, or {@code null} for the standard analyzer
     */
    static boolean isRedundantOption(String option, Object value, boolean fuzzy, @Nullable String valuesAnalyzerName) {
        RedundancyRule rule = REDUNDANCY_RULES.get(option);
        return rule != null && rule.test(value, fuzzy, valuesAnalyzerName);
    }

    /**
     * Whether no two query tokens share or span a position. A multi-word synonym overlaps tokens: the Lucene-query
     * path turns it into a phrase or synonym query, the token-stream path treats each token as a term. So options only
     * keep the token-stream path when this holds. A dropped stop word leaves a gap, which is fine: with {@code OR} the
     * Lucene-query path also matches any one term.
     */
    private boolean queryTermsDoNotOverlap(ToEvaluator toEvaluator) {
        try {
            // The analyzer the token-stream path matches with. Never closed: a registry analyzer is shared, and a new
            // standard analyzer is left to the GC.
            return TokenStreamMatching.termsDoNotOverlap(
                resolveValuesAnalyzer(toEvaluator),
                RuntimeSearch.CONTENT_FIELD,
                queryAsObject().toString()
            );
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to tokenize query string", e);
        }
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        if (false == isRuntimeSearch()) {
            // we push down match to the shards as a Lucene query.
            return super.toEvaluator(toEvaluator);
        }

        // Text fields keep analyzer-based matching; every other type compares the query value against the field block directly.
        if (field.dataType() == TEXT && matchesWithTokenStream(toEvaluator)) {
            return runtimeTextEvaluator(toEvaluator, terms -> new TokenStreamMatching.AnyTerm(Set.copyOf(terms)));
        }
        // When options change what is matched, we build a Lucene query
        if (field.dataType() == TEXT) {
            Map<String, Object> opts = matchQueryOptions();
            return textEvaluatorForQueryWithOptions(
                new MatchQuery(source(), RuntimeSearch.CONTENT_FIELD, queryAsObject(), opts),
                opts,
                toEvaluator
            );
        }

        Object queryValue;
        try {
            queryValue = queryAsRuntimeSearchValue(field.dataType(), query().dataType(), Foldables.queryAsObject(query(), sourceText()));
        } catch (InvalidArgumentException | IllegalArgumentException e) {
            if (isLenient()) {
                return ConstantEvaluators.CONSTANT_FALSE_FACTORY;
            }
            throw e;
        }
        return switch (PlannerUtils.toElementType(field.dataType())) {
            case BYTES_REF -> new RuntimeSearchBytesRefEvaluator.Factory(
                source(),
                toEvaluator.apply(field()),
                (BytesRef) queryValue,
                context -> new BytesRef()
            );
            case BOOLEAN -> new MatchBooleanEvaluator.Factory(source(), toEvaluator.apply(field()), (Boolean) queryValue);
            case DOUBLE -> new MatchDoubleEvaluator.Factory(source(), toEvaluator.apply(field()), (Double) queryValue);
            case LONG -> new MatchLongEvaluator.Factory(source(), toEvaluator.apply(field()), (Long) queryValue);
            case INT -> new MatchIntegerEvaluator.Factory(source(), toEvaluator.apply(field()), (Integer) queryValue);
            default -> throw EsqlIllegalArgumentException.illegalDataType(field.dataType());
        };
    }

    @Override
    public boolean contributesToScore() {
        return true;
    }

    /**
     * Scores runtime matches with {@link RuntimeSearch}'s boolean-similarity semantics — there are no corpus
     * statistics to feed BM25 (for now ...) — so a row scores boost × (number of matched query term occurrences),
     * where a query term repeated N times weighs N. Non-text exact matches score 1.0.
     */
    @Override
    public ExpressionEvaluator.Factory toScorer(ToScorer toScorer) {
        if (false == isRuntimeSearch()) {
            // Pushed-down match is scored by running the Lucene query on the shard.
            return super.toScorer(toScorer);
        }

        if (field.dataType() == TEXT && matchesWithTokenStream(toScorer.toEvaluator())) {
            return runtimeTextScorer(toScorer);
        }
        // With options that change what is matched, score through the same Lucene query the boolean evaluator runs.
        if (field.dataType() == TEXT) {
            Map<String, Object> opts = matchQueryOptions();
            return textScoreEvaluatorForQueryWithOptions(
                new MatchQuery(source(), RuntimeSearch.CONTENT_FIELD, queryAsObject(), opts),
                opts,
                toScorer.toEvaluator()
            );
        }
        // Exact (non-text) matches: 1.0 on match, like a pushed-down term query under boolean similarity.
        return new RuntimeSearchScoreFromBooleanEvaluator.Factory(source(), toEvaluator(toScorer.toEvaluator()));
    }

    /**
     * The scoring counterpart of {@link #runtimeTextEvaluator}: analyzes each row with the same analyzer the
     * boolean evaluator uses — the declared values analyzer, standard by default; this is only used when scoring a
     * runtime match query without options or with only redundant ones (see {@link #matchesWithTokenStream}), so there
     * is no query-side override — and sums the weights of the
     * distinct query terms it contains, where a query term repeated N times weighs N — i.e. the same thing
     * {@link RuntimeSearch#textScoreEvaluatorForQuery} would yield for the same query.
     */
    private ExpressionEvaluator.Factory runtimeTextScorer(ToScorer toScorer) {
        Analyzer analyzer = resolveValuesAnalyzer(toScorer.toEvaluator());
        Map<BytesRef, Integer> queryTerms;
        try {
            queryTerms = TokenStreamMatching.analyzeTermsWithCounts(analyzer, RuntimeSearch.CONTENT_FIELD, queryAsObject().toString());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to tokenize query string", e);
        }
        if (queryTerms.isEmpty()) {
            return ConstantEvaluators.constantDouble(0.0);
        }
        int totalWeight = queryTerms.values().stream().mapToInt(Integer::intValue).sum();
        return new MatchScoreTokenStreamEvaluator.Factory(
            source(),
            toScorer.toEvaluator().apply(field()),
            analyzer,
            queryTerms,
            totalWeight,
            context -> new BytesRef()
        );
    }

    /**
     * Converts the folded query value into the typed value used by the runtime-search evaluators, in the same
     * representation that the field's block stores (encoded {@code ip}/{@code version}/{@code unsigned_long},
     * epoch millis for {@code datetime}, epoch nanos for {@code date_nanos}, ...). String queries are parsed with
     * the strict {@link EsqlDataTypeConverter} converters; numeric queries are coerced to the field's element type.
     * <p>
     * Not used for {@link DataType#TEXT}, which is matched through an analyzer rather than by value equality.
     * Kept package-private and static so the conversion matrix can be exercised directly in unit tests.
     *
     * @param fieldType  the data type of the field being matched
     * @param queryType  the data type of the query expression
     * @param queryValue the folded query value, as returned by {@link Foldables#queryAsObject}
     */
    static Object queryAsRuntimeSearchValue(DataType fieldType, DataType queryType, Object queryValue) {
        String queryString = queryValue instanceof BytesRef bytesRef ? bytesRef.utf8ToString() : null;
        return switch (PlannerUtils.toElementType(fieldType)) {
            case BYTES_REF -> {
                assert queryValue instanceof BytesRef;
                if (fieldType == IP && DataType.isString(queryType)) {
                    yield EsqlDataTypeConverter.stringToIP(queryString);
                }
                if (fieldType == VERSION && DataType.isString(queryType)) {
                    yield EsqlDataTypeConverter.stringToVersion(queryString);
                }
                yield queryValue;
            }
            case BOOLEAN -> queryString != null ? EsqlDataTypeConverter.stringToBoolean(queryString) : (Boolean) queryValue;
            case DOUBLE -> queryString != null ? EsqlDataTypeConverter.stringToDouble(queryString) : ((Number) queryValue).doubleValue();
            case LONG -> {
                Object value;
                if (fieldType == UNSIGNED_LONG) {
                    if (queryString != null) {
                        value = EsqlDataTypeConverter.stringToUnsignedLong(queryString);
                    } else if (queryType == UNSIGNED_LONG) {
                        value = ((Number) queryValue).longValue();
                    } else {
                        value = EsqlDataTypeConverter.longToUnsignedLong(((Number) queryValue).longValue(), true);
                    }
                } else if (fieldType == DATETIME) {
                    value = queryString != null ? EsqlDataTypeConverter.dateTimeToLong(queryString) : ((Number) queryValue).longValue();
                } else if (fieldType == DATE_NANOS) {
                    value = queryString != null ? EsqlDataTypeConverter.dateNanosToLong(queryString) : ((Number) queryValue).longValue();
                } else if (fieldType.isNumeric()) {
                    value = queryString != null ? EsqlDataTypeConverter.stringToLong(queryString) : ((Number) queryValue).longValue();
                } else {
                    value = queryValue;
                }
                if (false == value instanceof Long) {
                    throw EsqlIllegalArgumentException.illegalDataType(queryType);
                }
                yield value;
            }
            case INT -> queryString != null ? EsqlDataTypeConverter.stringToInt(queryString) : ((Number) queryValue).intValue();
            default -> throw EsqlIllegalArgumentException.illegalDataType(fieldType);
        };
    }

    @Evaluator(extraName = "Boolean", allNullsIsNull = false)
    static boolean processBoolean(@Position int position, BooleanBlock fieldBlock, @Fixed Boolean query) {
        if (fieldBlock == null) {
            return false;
        }
        return fieldBlock.hasValue(position, query);
    }

    @Evaluator(extraName = "Double", allNullsIsNull = false)
    static boolean processDouble(@Position int position, DoubleBlock fieldBlock, @Fixed Double query) {
        if (fieldBlock == null) {
            return false;
        }

        return fieldBlock.hasValue(position, query);
    }

    @Evaluator(extraName = "Long", allNullsIsNull = false)
    static boolean processLong(@Position int position, LongBlock fieldBlock, @Fixed Long query) {
        if (fieldBlock == null) {
            return false;
        }
        return fieldBlock.hasValue(position, query);
    }

    @Evaluator(extraName = "Integer", allNullsIsNull = false)
    static boolean processInteger(@Position int position, IntBlock fieldBlock, @Fixed Integer query) {
        if (fieldBlock == null) {
            return false;
        }
        return fieldBlock.hasValue(position, query);
    }

    @Evaluator(extraName = "ScoreTokenStream", allNullsIsNull = false)
    static double scoreTokenStream(
        @Position int position,
        BytesRefBlock fieldBlock,
        @Fixed Analyzer analyzer,
        @Fixed Map<BytesRef, Integer> queryTerms,
        @Fixed int totalWeight,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) BytesRef scratch
    ) {
        if (fieldBlock == null) {
            return 0.0;
        }
        final var valueCount = fieldBlock.getValueCount(position);
        final var startIndex = fieldBlock.getFirstValueIndex(position);

        // All values of the position form one document: the matched query terms are the union across values.
        Set<BytesRef> foundTerms = new HashSet<>();
        int score = 0;
        for (int valueIndex = startIndex; valueIndex < startIndex + valueCount && score < totalWeight; valueIndex++) {
            scratch = fieldBlock.getBytesRef(valueIndex, scratch);
            try (TokenStream stream = analyzer.tokenStream(RuntimeSearch.CONTENT_FIELD, scratch.utf8ToString())) {
                stream.reset();
                TermToBytesRefAttribute term = stream.addAttribute(TermToBytesRefAttribute.class);
                while (stream.incrementToken()) {
                    BytesRef token = term.getBytesRef();
                    Integer weight = queryTerms.get(token);
                    // The token attribute's BytesRef is reused between tokens, so the found set needs its own copy;
                    // check contains first to avoid allocating a copy for tokens already counted.
                    if (weight != null && foundTerms.contains(token) == false) {
                        foundTerms.add(BytesRef.deepCopyOf(token));
                        score += weight;
                        if (score >= totalWeight) {
                            break;
                        }
                    }
                }
                stream.end();
            } catch (IOException e) {
                // Score blocks must be dense (ScoreOperator reads them positionally), so an exception cannot become
                // a null position via warnExceptions. Analyzing an in-memory string does no IO and cannot throw.
                throw new UncheckedIOException(e);
            }
        }
        return score;
    }
}
