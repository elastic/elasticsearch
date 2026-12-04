/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisVerificationAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.MapParam;
import org.elasticsearch.xpack.esql.expression.function.OptionalArgument;
import org.elasticsearch.xpack.esql.expression.function.Options;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlScalarFunction;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static java.util.Map.entry;
import static org.elasticsearch.xpack.esql.common.Failure.fail;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FIRST;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.THIRD;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isString;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;
import static org.elasticsearch.xpack.esql.expression.Foldables.TypeResolutionValidator.forPreOptimizationValidation;
import static org.elasticsearch.xpack.esql.expression.Foldables.resolveTypeQuery;

/**
 * Returns the stored chunks of a {@code semantic_text} field that best match a query, ranked by the field's own embeddings rather than by
 * words as {@link TopSnippets} does.
 * <p>
 * Analysis replaces every call with a chunk column, so this class only carries the signature, options and validation. It is never
 * evaluated or serialized, and until the replacement exists the verifier rejects every call.
 * </p>
 */
public class TopSemanticChunks extends EsqlScalarFunction implements OptionalArgument, PostAnalysisVerificationAware {
    // No NamedWriteableRegistry.Entry: the function is replaced during analysis and never travels between nodes as itself.
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(TopSemanticChunks.class)
        .ternary(TopSemanticChunks::new)
        .name("top_semantic_chunks");

    public static final String NUM_CHUNKS = "num_chunks";
    public static final String ORDER = "order";
    public static final String NUM_WORDS = "num_words";
    public static final int DEFAULT_NUM_CHUNKS = 5;
    public static final int MAX_NUM_CHUNKS = 100;

    private static final String SCORE_ORDER = "score";
    private static final String DOC_ORDER = "none";

    public static final Map<String, DataType> ALLOWED_OPTIONS = Map.ofEntries(
        entry(NUM_CHUNKS, DataType.INTEGER),
        entry(ORDER, DataType.KEYWORD),
        entry(NUM_WORDS, DataType.INTEGER)
    );

    private final Expression field, query, options;

    /**
     * The options with defaults filled in. {@code scoreOrder} is {@code true} for {@code order: score} and {@code false} for
     * {@code order: none}; {@code numWords} of {@code 0} means no cap.
     */
    public record ChunkOptions(int numChunks, boolean scoreOrder, int numWords) {
        private static final ChunkOptions DEFAULT = new ChunkOptions(DEFAULT_NUM_CHUNKS, true, 0);
    }

    @FunctionInfo(
        returnType = "keyword",
        preview = true,
        description = "Returns the chunks of a `semantic_text` field that best match a query, as a multivalued `keyword`. "
            + "The chunks are the ones stored when the field was indexed, ranked by the similarity of their embeddings to the query."
    )
    public TopSemanticChunks(
        Source source,
        @Param(
            name = "field",
            type = { "text" },
            description = "The `semantic_text` field to take chunks from. Computed columns are not supported."
        ) Expression field,
        @Param(
            name = "query",
            type = { "keyword", "text" },
            hint = @Param.Hint(kind = Param.Hint.Kind.CONSTANT),
            description = "The text to rank the chunks against. It must be a constant."
        ) Expression query,
        @MapParam(
            name = "options",
            description = "(Optional) `TOP_SEMANTIC_CHUNKS` additional options as "
                + "[function named parameters](/reference/query-languages/esql/esql-syntax.md#esql-function-named-params).",
            optional = true,
            params = {
                @MapParam.MapParamEntry(
                    name = NUM_CHUNKS,
                    type = "integer",
                    description = "The maximum number of chunks to return, from 1 to 100. Defaults to 5.",
                    valueHint = { "3" }
                ),
                @MapParam.MapParamEntry(
                    name = ORDER,
                    type = "keyword",
                    description = "Order of the returned chunks: `score` (default, by relevance) or `none` (original text order).",
                    valueHint = { "score", "none" }
                ),
                @MapParam.MapParamEntry(
                    name = NUM_WORDS,
                    type = "integer",
                    description = "Cuts each returned chunk to its first N words. `0` (default) returns whole chunks.",
                    valueHint = { "50" }
                ) }
        ) Expression options
    ) {
        super(source, options == null ? List.of(field, query) : List.of(field, query, options));
        this.field = field;
        this.query = query;
        this.options = options;
    }

    @Override
    public DataType dataType() {
        return DataType.KEYWORD;
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }
        return isType(field, dt -> dt == DataType.TEXT, sourceText(), FIRST, "text").and(() -> isString(query, sourceText(), SECOND))
            .and(() -> resolveTypeQuery(query, sourceText(), forPreOptimizationValidation(query)))
            .and(this::resolveOptions);
    }

    private TypeResolution resolveOptions() {
        if (options == null) {
            return TypeResolution.TYPE_RESOLVED;
        }
        return Options.resolve(options, source(), THIRD, ALLOWED_OPTIONS, TopSemanticChunks::validateOptions);
    }

    private static void validateOptions(Map<String, Object> options) {
        if (options.get(NUM_CHUNKS) instanceof Number n && (n.intValue() < 1 || n.intValue() > MAX_NUM_CHUNKS)) {
            throw new InvalidArgumentException(
                "'{}' option must be an integer between 1 and {}, found [{}]",
                NUM_CHUNKS,
                MAX_NUM_CHUNKS,
                n
            );
        }
        Object order = options.get(ORDER);
        if (order != null && SCORE_ORDER.equals(order) == false && DOC_ORDER.equals(order) == false) {
            throw new InvalidArgumentException("'{}' option must be '{}' or '{}', found [{}]", ORDER, SCORE_ORDER, DOC_ORDER, order);
        }
        if (options.get(NUM_WORDS) instanceof Number n && n.intValue() < 0) {
            throw new InvalidArgumentException("'{}' option must be a non-negative integer, found [{}]", NUM_WORDS, n);
        }
    }

    /** Requires a resolved function: type resolution is what validates the options. */
    public ChunkOptions chunkOptions() {
        if (options == null) {
            return ChunkOptions.DEFAULT;
        }
        Map<String, Object> opts = new HashMap<>();
        Options.populateMap((MapExpression) options, opts, source(), THIRD, ALLOWED_OPTIONS);
        return new ChunkOptions(
            opts.get(NUM_CHUNKS) instanceof Number n ? n.intValue() : DEFAULT_NUM_CHUNKS,
            DOC_ORDER.equals(opts.get(ORDER)) == false,
            opts.get(NUM_WORDS) instanceof Number n ? n.intValue() : 0
        );
    }

    @Override
    public void postAnalysisVerification(Failures failures) {
        if (query.foldable() == false) {
            failures.add(fail(query, "second argument of [{}] must be a constant, received [{}]", sourceText(), Expressions.name(query)));
        }
        failures.add(fail(this, "[TOP_SEMANTIC_CHUNKS] is not available yet"));
    }

    /** Never folds: there is no evaluator to fold with, even when every argument is a literal. */
    @Override
    public boolean foldable() {
        return false;
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new TopSemanticChunks(source(), newChildren.get(0), newChildren.get(1), newChildren.size() > 2 ? newChildren.get(2) : null);
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, TopSemanticChunks::new, field, query, options);
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("TOP_SEMANTIC_CHUNKS must be replaced during analysis");
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("TOP_SEMANTIC_CHUNKS must be replaced during analysis");
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        throw new UnsupportedOperationException("TOP_SEMANTIC_CHUNKS must be replaced during analysis");
    }
}
