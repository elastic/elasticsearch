/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.parser;

import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.TokenSource;
import org.antlr.v4.runtime.VocabularyImpl;
import org.antlr.v4.runtime.atn.PredictionMode;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.PlanJsonLog;
import org.elasticsearch.xpack.esql.plan.QuerySetting;
import org.elasticsearch.xpack.esql.plan.QuerySettingDef;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.SettingsValidationContext;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.util.BitSet;
import java.util.EmptyStackException;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.util.stream.Collectors.joining;
import static org.elasticsearch.xpack.esql.core.util.StringUtils.isInteger;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.nameOrPosition;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.source;

public class EsqlParser {

    private static final Logger log = LogManager.getLogger(EsqlParser.class);

    /**
     * Maximum number of characters in an ESQL query. Antlr may parse the entire
     * query into tokens to make the choices, buffering the world. There's a lot we
     * can do in the grammar to prevent that, but let's be paranoid and assume we'll
     * fail at preventing antlr from slurping in the world. Instead, let's make sure
     * that the world just isn't that big.
     */
    public static final int MAX_LENGTH = 1_000_000;

    private static void replaceSymbolWithLiteral(Map<String, String> symbolReplacements, String[] literalNames, String[] symbolicNames) {
        for (int i = 0, replacements = symbolReplacements.size(); i < symbolicNames.length && replacements > 0; i++) {
            String symName = symbolicNames[i];
            if (symName != null) {
                String replacement = symbolReplacements.get(symName);
                if (replacement != null && literalNames[i] == null) {
                    // literals are single quoted
                    literalNames[i] = "'" + replacement + "'";
                    replacements--;
                }
            }
        }
    }

    /**
     * Add the literal name to a number of tokens that due to ANTLR internals/ATN
     * have their symbolic name returns instead during error reporting.
     * When reporting token errors, ANTLR uses the Vocabulary class to get the displayName
     * (if set), otherwise falls back to the literal one and eventually uses the symbol name.
     * Since the Vocabulary is static and not pluggable, this code modifies the underlying
     * arrays by setting the literal string manually based on the token index.
     * This is needed since some symbols, especially around setting up the mode, end up losing
     * their literal representation.
     * NB: this code is highly dependent on the ANTLR internals and thus will likely break
     * during upgrades.
     * NB: Can't use this for replacing DEV_ since the Vocabular is static while DEV_ replacement occurs per runtime configuration
     */
    static {
        Map<String, String> symbolReplacements = Map.of("LP", "(", "OPENING_BRACKET", "[");

        // the vocabularies have the same content however are different instances
        // for extra reliability, perform the replacement for each map
        VocabularyImpl parserVocab = (VocabularyImpl) EsqlBaseParser.VOCABULARY;
        replaceSymbolWithLiteral(symbolReplacements, parserVocab.getLiteralNames(), parserVocab.getSymbolicNames());

        VocabularyImpl lexerVocab = (VocabularyImpl) EsqlBaseLexer.VOCABULARY;
        replaceSymbolWithLiteral(symbolReplacements, lexerVocab.getLiteralNames(), lexerVocab.getSymbolicNames());
    }

    private final EsqlConfig config;

    public EsqlParser(EsqlConfig config) {
        this.config = config;
    }

    // testing utility
    public LogicalPlan parseQuery(String query) {
        return parseQuery(query, new QueryParams());
    }

    /**
     * Like {@link #parseQuery(String)}, but warns about column names starting with {@code _} only if
     * {@code warnReservedColumnNames} is set. Meant for tests that parse a query just to rewrite it: the warnings are recorded in the
     * thread contexts of the running nodes, which outlive the test, so they would show up in the responses of later queries.
     */
    // testing utility
    public LogicalPlan parseQuery(String query, boolean warnReservedColumnNames) {
        return parseQuery(query, new QueryParams(), warnReservedColumnNames);
    }

    /**
     * Like {@link #parseQuery(String, boolean)}, with the parameters of the query.
     */
    // testing utility
    public LogicalPlan parseQuery(String query, QueryParams params, boolean warnReservedColumnNames) {
        return invokeParser(
            query,
            params,
            new InferenceSettings(Settings.EMPTY),
            null,
            QueryPragmas.EMPTY,
            EsqlFlags.DEFAULTS,
            anyParamValue(Map.of()),
            warnReservedColumnNames,
            EsqlBaseParser::singleStatement,
            AstBuilder::plan
        );
    }

    // testing utility
    public LogicalPlan parseQuery(String query, QueryParams params) {
        return parseQuery(query, params, new InferenceSettings(Settings.EMPTY));
    }

    // testing utility
    public LogicalPlan parseQuery(String query, QueryParams params, InferenceSettings inferenceSettings) {
        if (log.isDebugEnabled()) {
            log.debug("Parsing as statement: {}", query);
        }
        return invokeParser(
            query,
            params,
            inferenceSettings,
            null,
            QueryPragmas.EMPTY,
            EsqlFlags.DEFAULTS,
            anyParamValue(Map.of()),
            true,
            EsqlBaseParser::singleStatement,
            AstBuilder::plan
        );
    }

    // testing utility
    public EsqlStatement createStatement(String query) {
        return createStatement(query, new QueryParams());
    }

    /**
     * Like {@link #createStatement(String)}, but warns about column names starting with {@code _} only if
     * {@code warnReservedColumnNames} is set, for tests that use such names without being about them.
     */
    // testing utility
    public EsqlStatement createStatement(String query, boolean warnReservedColumnNames) {
        var parsed = createStatement(
            query,
            new QueryParams(),
            new InferenceSettings(Settings.EMPTY),
            null,
            QueryPragmas.EMPTY,
            EsqlFlags.DEFAULTS,
            anyParamValue(Map.of()),
            warnReservedColumnNames
        );
        QuerySettings.validate(parsed, new SettingsValidationContext(false, config.isDevVersion())); // TODO: wire CPS in
        return parsed;
    }

    // testing utility
    public EsqlStatement unvalidatedStatement(String query, QueryParams params) {
        return createStatement(
            query,
            params,
            new InferenceSettings(Settings.EMPTY),
            null,
            QueryPragmas.EMPTY,
            EsqlFlags.DEFAULTS,
            anyParamValue(Map.of()),
            true
        );
    }

    // testing utility
    public EsqlStatement createStatement(String query, QueryParams params) {
        var parsed = parse(query, params, new InferenceSettings(Settings.EMPTY));
        QuerySettings.validate(parsed, new SettingsValidationContext(false, config.isDevVersion())); // TODO: wire CPS in
        return parsed;
    }

    /**
     * Parses the given query into an {@link EsqlStatement}. Note that query settings (accessible via
     * {@link EsqlStatement#settings()}) are <em>not</em> validated by this method — the caller is responsible for
     * performing any necessary validation before using them.
     */
    public EsqlStatement parse(String query, QueryParams params, InferenceSettings inferenceSettings) {
        return parse(query, params, inferenceSettings, QueryPragmas.EMPTY, EsqlFlags.DEFAULTS);
    }

    /**
     * Like {@link #parse(String, QueryParams, InferenceSettings)}, with the pragmas of the query and the cluster flags, which supply
     * the limits the statement is checked against while it is built: the commands it may have, counting the main query and all its
     * subqueries together, and the leaf branches it may have, checked at every FORK.
     */
    public EsqlStatement parse(
        String query,
        QueryParams params,
        InferenceSettings inferenceSettings,
        QueryPragmas pragmas,
        EsqlFlags flags
    ) {
        return parse(query, params, inferenceSettings, pragmas, flags, Map.of());
    }

    /**
     * Like {@link #parse(String, QueryParams, InferenceSettings, QueryPragmas, EsqlFlags)}, with the settings of the request, which
     * the parser needs for the settings that change how it reads the query, as {@link QuerySettings#PARAM_ANY_VALUE} does.
     */
    public EsqlStatement parse(
        String query,
        QueryParams params,
        InferenceSettings inferenceSettings,
        QueryPragmas pragmas,
        EsqlFlags flags,
        Map<QuerySettingDef<?>, Object> requestSettings
    ) {
        var parsed = createStatement(query, params, inferenceSettings, null, pragmas, flags, anyParamValue(requestSettings), true);
        if (log.isDebugEnabled()) {
            log.debug("Parsed logical plan:\n{}", parsed.plan());
            log.debug("Parsed settings:\n[{}]", parsed.settings().stream().map(QuerySetting::toString).collect(joining("; ")));
        }
        PlanJsonLog.debug(PlanJsonLog.Stage.PARSED, parsed.plan());
        return parsed;
    }

    /**
     * Parse a view query with the given view name. The view name is used to tag all Source objects
     * so they can be correctly deserialized when the view positions exceed the outer query's length.
     * A view definition may {@code SET} only the settings that are scoped at view boundaries for callers
     * ({@code unmapped_fields}, {@code wildcards_match_views}, {@code wildcards_match_datasets}); any other
     * setting is rejected with a {@link ParsingException} — see {@link ViewQuerySettings#validate}. A setting the
     * definition does not {@code SET} takes its cluster default, such as {@code esql.query.settings.unmapped_fields}, as it
     * would in a query run on its own; see {@link ViewQuerySettings}.
     * <p>
     * A view has no reserved value for {@link QuerySettings#PARAM_ANY_VALUE}: it can't take parameters, as they are not part of its
     * definition, so there is nothing to recognize, and the value of the caller doesn't apply inside it.
     */
    public EsqlStatement parseView(
        String query,
        QueryParams params,
        InferenceSettings inferenceSettings,
        String viewName,
        QueryPragmas pragmas,
        EsqlFlags flags
    ) {
        return parseView(query, params, inferenceSettings, viewName, pragmas, flags, false);
    }

    /**
     * Like {@link #parseView(String, QueryParams, InferenceSettings, String, QueryPragmas, EsqlFlags)}, but also warns about
     * column names in the definition that start with {@code _} if {@code warnReservedColumnNames} is set. That is meant for when
     * a view is created or updated, so its author learns about such names once. When a query reads from a view, the definition
     * is parsed again; warning then would repeat on every query, pointing into a definition the user may not be able to change.
     */
    public EsqlStatement parseView(
        String query,
        QueryParams params,
        InferenceSettings inferenceSettings,
        String viewName,
        QueryPragmas pragmas,
        EsqlFlags flags,
        boolean warnReservedColumnNames
    ) {
        var parsed = createStatement(query, params, inferenceSettings, viewName, pragmas, flags, null, warnReservedColumnNames);
        if (log.isDebugEnabled()) {
            log.debug("Parsed view '{}' logical plan:\n{}", viewName, parsed.plan());
            log.debug("Parsed settings:\n[{}]", parsed.settings().stream().map(QuerySetting::toString).collect(joining("; ")));
        }
        parsed.plan()
            .forEachDown(Into.class, into -> { throw new ParsingException(into.source(), "INTO is not allowed in a view definition"); });
        PlanJsonLog.debug(PlanJsonLog.Stage.PARSED, viewName, parsed.plan());
        ViewQuerySettings.validate(parsed.settings(), parsed);
        return parsed;
    }

    private EsqlStatement createStatement(
        String query,
        QueryParams params,
        InferenceSettings inferenceSettings,
        String viewName,
        QueryPragmas pragmas,
        EsqlFlags flags,
        @Nullable String anyParamValue,
        boolean warnReservedColumnNames
    ) {
        if (log.isDebugEnabled()) {
            log.debug("Parsing as statement: {}", query);
        }
        return invokeParser(
            query,
            params,
            inferenceSettings,
            viewName,
            pragmas,
            flags,
            anyParamValue,
            warnReservedColumnNames,
            EsqlBaseParser::statements,
            AstBuilder::statement
        );
    }

    /**
     * The value of {@link QuerySettings#PARAM_ANY_VALUE} the parser starts with: the request's or the default, or {@code null}
     * on release builds, where the setting is snapshot-only and the default must not be live. The rest of the settings are
     * resolved after parsing, with the {@code SET}s of the statement, which the parser applies to this value as they come.
     */
    @Nullable
    String anyParamValue(Map<QuerySettingDef<?>, Object> requestSettings) {
        if (EsqlCapabilities.Cap.PARAM_ANY_VALUE.isEnabled() == false) {
            return null;
        }
        // The request value is not validated here: a SET of the statement may override it, so it is validated with the rest of the
        // settings once the final value is known. An invalid one only has to not be used meanwhile.
        if (requestSettings.get(QuerySettings.PARAM_ANY_VALUE) instanceof String value && value.isEmpty() == false) {
            return value;
        }
        return QuerySettings.PARAM_ANY_VALUE_DEFAULT;
    }

    private record ParserPipeline(CommonTokenStream tokenStream, EsqlBaseParser parser) {}

    private ParserPipeline createParserPipeline(String query, QueryParams params) {
        EsqlBaseLexer lexer = new EsqlBaseLexer(CharStreams.fromString(query));
        lexer.removeErrorListeners();
        lexer.addErrorListener(ERROR_LISTENER);
        lexer.setEsqlConfig(config);
        TokenSource tokenSource = new ParametrizedTokenSource(lexer, params);
        CommonTokenStream tokenStream = new CommonTokenStream(tokenSource);
        EsqlBaseParser parser = new EsqlBaseParser(tokenStream);
        parser.addParseListener(new PostProcessor());
        parser.removeErrorListeners();
        parser.addErrorListener(ERROR_LISTENER);
        parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
        parser.setEsqlConfig(config);
        return new ParserPipeline(tokenStream, parser);
    }

    @SuppressForbidden(reason = "TODO: replace with manual depth tracking before the overflow occurs")
    private <T> T invokeParser(
        String query,
        QueryParams params,
        InferenceSettings inferenceSettings,
        String viewName,
        QueryPragmas pragmas,
        EsqlFlags flags,
        @Nullable String anyParamValue,
        boolean warnReservedColumnNames,
        Function<EsqlBaseParser, ParserRuleContext> parseFunction,
        BiFunction<AstBuilder, ParserRuleContext, T> result
    ) {
        if (query.length() > MAX_LENGTH) {
            throw new ParsingException("ESQL statement is too large [{} characters > {}]", query.length(), MAX_LENGTH);
        }
        try {
            ParserPipeline pipeline = createParserPipeline(query, params);

            // Pre-scan the token stream for expression depth and complexity BEFORE invoking ANTLR's
            // recursive-descent parser.
            boolean lexed;
            try {
                pipeline.tokenStream().fill();
                lexed = true;
            } catch (ParsingException pe) {
                lexed = false;
            }
            // If the lexer failed, the buffer still holds the tokens before the invalid character. Those are the only tokens the
            // parser can work on before reporting the error, so they must respect the limits too.
            checkTokenLimits(pipeline.tokenStream().getTokens(), flags.maxBinaryOperatorsPerExpression(), flags.maxParenthesesCount());
            if (lexed == false) {
                // Lexer error during fill() — rebuild the entire pipeline from scratch so the
                // parser runs lazily and reports the same error as without this pre-scan.
                pipeline = createParserPipeline(query, params);
            }

            ParserRuleContext tree = parseFunction.apply(pipeline.parser());

            if (log.isTraceEnabled()) {
                log.trace("Parse tree: {}", tree.toStringTree());
            }

            AstBuilder builder = new AstBuilder(
                new ExpressionBuilder.ParsingContext(params, inferenceSettings, viewName, pragmas, flags, anyParamValue)
            );
            T parsed = result.apply(builder, tree);
            if (warnReservedColumnNames) {
                builder.addReservedColumnNameWarning();
            }
            return parsed;
        } catch (StackOverflowError e) { // TODO: unsafe - replace with manual depth tracking
            throw new ParsingException("ESQL statement is too large, causing stack overflow when generating the parsing tree: [{}]", query);
            // likely thrown by an invalid popMode (such as extra closing parenthesis)
        } catch (EmptyStackException ese) {
            throw new ParsingException("Invalid query [{}]", query);
        }
    }

    private static void checkTokenLimits(List<Token> tokens, int maxBinaryOperators, int maxParenthesesCount) {
        // the setting counts the opening and the closing parentheses, a valid query has as many of each
        int maxLeftParentheses = maxParenthesesCount / 2;
        int depth = 0;
        int prefixChain = 0;
        int binaryOperators = 0;
        int leftParentheses = 0;
        for (Token token : tokens) {
            int type = token.getType();
            switch (type) {
                // The source-function name token carries its own '(': the lexer folds the two together because
                // that is how it tells a call from an index pattern. So nothing emits LP for a call while the
                // closing ')' still emits RP, and counted only there every call leaves depth one lower for the
                // rest of the query -- after which an expression nests that much deeper than the limit allows,
                // and a comma inside it reads as a top-level separator. Counted as the parenthesis it contains.
                case EsqlBaseLexer.LP, EsqlBaseLexer.DEV_SOURCE_FUNCTION_NAME -> {
                    depth++;
                    leftParentheses++;
                }
                case EsqlBaseLexer.RP -> depth--;
                case EsqlBaseLexer.NOT, EsqlBaseLexer.MINUS, EsqlBaseLexer.PLUS -> prefixChain++;
                default -> prefixChain = 0;
            }
            if (depth + prefixChain > ExpressionBuilder.MAX_EXPRESSION_DEPTH) {
                throw new ParsingException(
                    "ES|QL statement exceeded the maximum expression depth allowed ({})",
                    ExpressionBuilder.MAX_EXPRESSION_DEPTH
                );
            }
            // depth can be negative for an invalid query with an unmatched right parenthesis, which is reported by the parser
            boolean topLevelSeparator = depth <= 0
                && (type == EsqlBaseLexer.COMMA || type == EsqlBaseLexer.PIPE || type == EsqlBaseLexer.SEMICOLON);
            if (type == EsqlBaseLexer.COMMA || topLevelSeparator) {
                binaryOperators = 0;
            }
            if (topLevelSeparator) {
                leftParentheses = 0;
            }
            if (isBinaryOperator(type) && ++binaryOperators > maxBinaryOperators) {
                throw new ParsingException(
                    "ES|QL statement exceeded the maximum number of binary operators allowed between commas or pipes ({}), "
                        + "set by the [{}] cluster setting",
                    maxBinaryOperators,
                    EsqlFlags.ESQL_MAX_BINARY_OPERATORS_PER_EXPRESSION.getKey()
                );
            }
            if (leftParentheses > maxLeftParentheses) {
                throw new ParsingException(
                    "ES|QL statement exceeded the maximum number of left parentheses allowed in an expression ({}), "
                        + "which is half of the [{}] cluster setting",
                    maxLeftParentheses,
                    EsqlFlags.ESQL_MAX_PARENTHESES_COUNT.getKey()
                );
            }
        }
    }

    private static boolean isBinaryOperator(int tokenType) {
        return switch (tokenType) {
            case EsqlBaseLexer.PLUS, EsqlBaseLexer.MINUS, EsqlBaseLexer.ASTERISK, EsqlBaseLexer.SLASH, EsqlBaseLexer.PERCENT,
                EsqlBaseLexer.EQ, EsqlBaseLexer.CIEQ, EsqlBaseLexer.NEQ, EsqlBaseLexer.LT, EsqlBaseLexer.LTE, EsqlBaseLexer.GT,
                EsqlBaseLexer.GTE, EsqlBaseLexer.AND, EsqlBaseLexer.OR, EsqlBaseLexer.CAST_OP -> true;
            default -> false;
        };
    }

    private class PostProcessor extends EsqlBaseParserBaseListener {
        @Override
        public void exitFunctionExpression(EsqlBaseParser.FunctionExpressionContext ctx) {
            // TODO remove this at some point
            EsqlBaseParser.FunctionNameContext identifier = ctx.functionName();
            if (identifier.getText().equalsIgnoreCase("is_null")) {
                throw new ParsingException(
                    source(ctx),
                    "is_null function is not supported anymore, please use 'is null'/'is not null' predicates instead"
                );
            }
        }
    }

    private static final BaseErrorListener ERROR_LISTENER = new BaseErrorListener() {
        // replace entries that start with <comma?><space?>DEV_<space?>
        private final Pattern REPLACE_DEV = Pattern.compile(",*\\s*DEV_\\w+\\s*");

        @Override
        public void syntaxError(
            Recognizer<?, ?> recognizer,
            Object offendingSymbol,
            int line,
            int charPositionInLine,
            String message,
            RecognitionException e
        ) {
            if (recognizer instanceof EsqlBaseParser parser) {
                Matcher m;

                if (parser.isDevVersion() == false) {
                    m = REPLACE_DEV.matcher(message);
                    message = m.replaceAll(StringUtils.EMPTY);
                }
            }
            throw new ParsingException(message, e, line, charPositionInLine);
        }
    };

    /**
     * Finds all parameter tokens (?) and associates them with actual parameter values.
     * <p>
     * Parameters are positional and we know where parameters occurred in the original stream in order to associate them
     * with actual values.
     */
    private static class ParametrizedTokenSource extends DelegatingTokenSource {
        private static String message = "Inconsistent parameter declaration, "
            + "use one of positional, named or anonymous params but not a combination of ";

        private QueryParams params;
        private BitSet paramTypes = new BitSet(3);
        private int param = 1;

        ParametrizedTokenSource(TokenSource delegate, QueryParams params) {
            super(delegate);
            this.params = params;
        }

        @Override
        public Token nextToken() {
            Token token = delegate.nextToken();
            if (token.getType() == EsqlBaseLexer.PARAM || token.getType() == EsqlBaseLexer.DOUBLE_PARAMS) {
                checkAnonymousParam(token);
                if (param > params.size()) {
                    throw new ParsingException(source(token), "Not enough actual parameters {}", params.size());
                }
                params.addTokenParam(token, params.get(param));
                param++;
            }

            String nameOrPosition = nameOrPosition(token);
            if (nameOrPosition.isBlank() == false) {
                if (isInteger(nameOrPosition)) {
                    checkPositionalParam(token);
                } else {
                    checkNamedParam(token);
                }
            }
            return token;
        }

        private void checkAnonymousParam(Token token) {
            paramTypes.set(0);
            if (paramTypes.cardinality() > 1) {
                throw new ParsingException(source(token), message + "anonymous and " + (paramTypes.get(1) ? "named" : "positional"));
            }
        }

        private void checkNamedParam(Token token) {
            paramTypes.set(1);
            if (paramTypes.cardinality() > 1) {
                throw new ParsingException(source(token), message + "named and " + (paramTypes.get(0) ? "anonymous" : "positional"));
            }
        }

        private void checkPositionalParam(Token token) {
            paramTypes.set(2);
            if (paramTypes.cardinality() > 1) {
                throw new ParsingException(source(token), message + "positional and " + (paramTypes.get(0) ? "anonymous" : "named"));
            }
        }
    }
}
