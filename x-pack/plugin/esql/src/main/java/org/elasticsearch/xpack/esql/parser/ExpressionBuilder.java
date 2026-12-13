/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser;

import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.CharacterRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.Build;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.capabilities.ConfigurationAware;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Lambda;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedStar;
import org.elasticsearch.xpack.esql.core.expression.function.Function;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.RLikePattern;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.RLikePatternList;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPatternList;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.DateUtils;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.expression.AnyParam;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.UnresolvedNamePattern;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FilteredExpression;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchOperator;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToCounter;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToGauge;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.DeferredRegexExpression;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLikeList;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLikeList;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mod;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Neg;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Sub;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.InsensitiveEquals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.math.BigInteger;
import java.time.Duration;
import java.time.ZoneId;
import java.time.temporal.TemporalAmount;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_PERIOD;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.TEXT;
import static org.elasticsearch.xpack.esql.core.type.DataType.TIME_DURATION;
import static org.elasticsearch.xpack.esql.core.util.NumericUtils.asLongUnsigned;
import static org.elasticsearch.xpack.esql.core.util.NumericUtils.unsignedLongAsNumber;
import static org.elasticsearch.xpack.esql.core.util.StringUtils.WILDCARD;
import static org.elasticsearch.xpack.esql.core.util.StringUtils.isInteger;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.ParamClassification.IDENTIFIER;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.ParamClassification.PATTERN;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.ParamClassification.VALUE;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.nameOrPosition;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.promqlNameOrPosition;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.typedParsing;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.visitList;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.bigIntegerToUnsignedLong;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.parseTemporalAmount;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.stringToIntegral;

public abstract class ExpressionBuilder extends IdentifierBuilder {

    private int expressionDepth = 0;

    /**
     * Maximum depth for nested expressions.
     * Avoids StackOverflowErrors at parse time with very convoluted expressions,
     * eg. EVAL x = sin(sin(sin(sin(sin(sin(sin(sin(sin(....sin(x)....)
     * ANTLR parser is recursive, so the only way to prevent a StackOverflow is to detect how
     * deep we are in the expression parsing and abort the query execution after a threshold
     * <p>
     * This value is defined empirically, but the actual stack limit is highly
     * dependent on the JVM and on the JIT.
     * <p>
     * A value of 500 proved to be right below the stack limit, but it still triggered
     * some CI failures (once every ~2000 iterations). see https://github.com/elastic/elasticsearch/issues/109846
     * Even though we didn't manage to reproduce the problem in real conditions, we decided
     * to reduce the max allowed depth to 400 (that is still a pretty reasonable limit for real use cases) and be more safe.
     * <p>
     * With JDK 26 on Linux, ANTLR stack overflow was observed at 398 nested function calls, so the limit
     * was reduced to 300 to provide a safety margin across JVM versions and platforms.
     */
    public static final int MAX_EXPRESSION_DEPTH = 300;

    /**
     * Sentinel returned by {@link #visitInputNamedOrPositionalParam} when a named or positional
     * parameter reference in the query has no matching entry in the request's parameter list.
     * The "Unknown query parameter" parsing error is recorded at the return site; callers that
     * receive this value should skip the segment rather than treating it as a real null literal.
     * <p>
     * This is intentionally distinct from {@link Literal#NULL} so that the two cannot be confused
     * by reference equality: {@code Literal.NULL} is a general-purpose null literal that may
     * appear legitimately in the expression tree, whereas {@code MISSING_PARAMETER} only ever
     * comes from an unresolved parameter reference.
     */
    static final Literal MISSING_PARAMETER = new Literal(Source.EMPTY, null, DataType.NULL);

    protected final ParsingContext context;

    /**
     * The column names starting with {@code _} that the query defines, collected by {@link #warnIfReservedColumnName}. A builder
     * parses a single query, and {@link #addReservedColumnNameWarning} reports them all in one warning once it is done.
     */
    private final List<ReservedColumnName> reservedColumnNames = new ArrayList<>();

    private record ReservedColumnName(int line, int column, String name) {}

    /**
     * @param pragmas the pragmas of the query, which override the cluster limits in {@code flags} for this query
     * @param flags the cluster-wide ES|QL settings
     * @param anyParamValue the value of the {@code param_any_value} setting resolved from the request and the defaults, which a
     *                      {@code SET} in the query can still override, or {@code null} if the parser must not recognize any
     *                      reserved value, which is the case on release builds
     */
    public record ParsingContext(
        QueryParams params,
        InferenceSettings inferenceSettings,
        String viewName,
        QueryPragmas pragmas,
        EsqlFlags flags,
        @Nullable String anyParamValue
    ) {

        /** Maximum number of commands in a statement, counting the main query and all its subqueries together. */
        public int maxCommandCount() {
            return pragmas.maxCommandCount(flags.maxCommandCount());
        }
    }

    /**
     * The value of {@code param_any_value} that applies to the statement being built: it starts as the one in the
     * {@link ParsingContext}, and a {@code SET param_any_value} in the statement replaces it, which
     * {@code LogicalPlanBuilder#visitStatements} does before it visits the query. It belongs to this builder, which only builds one
     * statement, and not to the {@link QueryParams}, which are shared with the parsing of other statements of the same request, such
     * as the views.
     */
    @Nullable
    private String anyParamValue;

    ExpressionBuilder(ParsingContext context) {
        this.context = context;
        this.anyParamValue = context.anyParamValue();
    }

    private AnyParam anyParam(Source source, boolean field) {
        return new AnyParam(source, source.text(), anyParamValue(), field);
    }

    /** The value of {@code param_any_value} that applies to the statement being built, or {@code null} if none is recognized. */
    @Nullable
    String anyParamValue() {
        return anyParamValue;
    }

    void anyParamValue(@Nullable String anyParamValue) {
        this.anyParamValue = anyParamValue;
    }

    /**
     * Throws the error for a parameter with the reserved value where nothing could replace it.
     *
     * @param where what to say about the position, such as {@code "in this position"}
     */
    static ParsingException anyParamError(String anyParamValue, Source source, String parameterText, String where) {
        return new ParsingException(source, AnyParam.errorMessage(parameterText, anyParamValue, where));
    }

    /**
     * Rejects {@code param} if it stands for "Any", where only a normal value makes sense, like in a PromQL query.
     *
     * @param anyParamValue the reserved value of the statement being parsed, or {@code null} if none is recognized
     */
    public static void rejectAnyParam(
        QueryParams params,
        @Nullable String anyParamValue,
        @Nullable QueryParam param,
        Source source,
        String parameterText
    ) {
        if (params.isAny(param, anyParamValue)) {
            throw anyParamError(anyParamValue, source, parameterText, "in a PromQL query");
        }
    }

    /**
     * A parameter can stand for "Any" only where an expression is allowed, as that is the only place where the
     * parser can still drop it or the analyzer can replace it. The same {@code ?param} is a plain constant elsewhere, in a
     * {@code LIMIT}, an option or a name, and nothing handles "Any" there.
     */
    private static boolean isExpressionPosition(EsqlBaseParser.ParameterContext ctx) {
        return ctx.getParent() instanceof EsqlBaseParser.InputParameterContext constant
            && constant.getParent() instanceof EsqlBaseParser.ConstantDefaultContext;
    }

    /**
     * Whether the parameter is the value of a {@code SET}. The reserved value is not recognized there: the value that applies is
     * the one after all the {@code SET}s of the statement, and a {@code SET} value is decided before the later ones are known, so
     * recognizing it would depend on the order of the {@code SET}s. It is a plain value instead, which the settings validation
     * accepts or rejects as for any other value, so a setting that can't take it fails with its usual error. That includes a
     * parameter nested in the value, like the one in {@code SET approximation = {"rows": ?x}}.
     */
    private static boolean isSetValue(EsqlBaseParser.ParameterContext ctx) {
        for (ParserRuleContext parent = ctx.getParent(); parent != null; parent = parent.getParent()) {
            if (parent instanceof EsqlBaseParser.SetFieldContext) {
                return true;
            }
        }
        return false;
    }

    private Expression visitParameter(EsqlBaseParser.ParameterContext ctx, QueryParam param) {
        Source source = source(ctx);
        if (context.params().isAny(param, anyParamValue) && isSetValue(ctx) == false) {
            if (isExpressionPosition(ctx) == false) {
                boolean name = ctx.getParent() instanceof EsqlBaseParser.IdentifierPatternContext
                    || ctx.getParent() instanceof EsqlBaseParser.IdentifierOrParameterContext;
                throw anyParamError(anyParamValue, source, source.text(), name ? "as an identifier or pattern" : "in this position");
            }
            return anyParam(source, param.classification() == IDENTIFIER);
        }
        return visitParam(source, param);
    }

    /**
     * Creates a Source from the given parse tree context, tagged with the view name if parsing a view.
     * This shadows the static import from ParserUtils to ensure all Sources are properly tagged.
     */
    protected Source source(ParseTree ctx) {
        return tagSource(ParserUtils.source(ctx));
    }

    protected Source source(TerminalNode terminalNode) {
        return tagSource(ParserUtils.source(terminalNode));
    }

    protected Source source(ParserRuleContext parserRuleContext) {
        return tagSource(ParserUtils.source(parserRuleContext));
    }

    protected Source source(Token token) {
        return tagSource(ParserUtils.source(token));
    }

    protected Source source(ParserRuleContext begin, ParserRuleContext end) {
        return tagSource(ParserUtils.source(begin, end));
    }

    protected Source source(TerminalNode begin, ParserRuleContext end) {
        return tagSource(ParserUtils.source(begin, end));
    }

    protected Source source(Token start, Token stop) {
        return tagSource(ParserUtils.source(start, stop));
    }

    private Source tagSource(Source source) {
        if (context.viewName() == null || source == Source.EMPTY) {
            return source;
        }
        return source.withViewName(context.viewName());
    }

    protected Expression expression(ParseTree ctx) {
        expressionDepth++;
        if (expressionDepth > MAX_EXPRESSION_DEPTH) {
            throw new ParsingException(
                "ES|QL statement exceeded the maximum expression depth allowed ({}): [{}]",
                MAX_EXPRESSION_DEPTH,
                ctx.getParent().getText()
            );
        }
        try {
            return typedParsing(this, ctx, Expression.class);
        } finally {
            expressionDepth--;
        }
    }

    protected List<Expression> expressions(List<? extends ParserRuleContext> contexts) {
        return visitList(this, contexts, Expression.class);
    }

    protected static ParsingException qualifiersUnsupportedInFieldDefinitions(Source source, String qualifiedName) {
        return new ParsingException(source, "Qualified names are not supported in field definitions, found [{}]", qualifiedName);
    }

    /**
     * Start of the warning from {@link #addReservedColumnNameWarning}, about the first column name starting with {@code _};
     * the arguments are its line, its column and the name. Further such names of the query are listed after it.
     */
    public static final String RESERVED_COLUMN_NAME_WARNING =
        "Line {}:{}: Column name [{}] starts with [_], which is reserved for internal columns";

    /**
     * How many column names starting with {@code _} the warning lists besides the first one, to bound the size of the header.
     */
    static final int MAX_LISTED_RESERVED_COLUMN_NAMES = 10;

    /**
     * Records that the query explicitly names a new column with a leading {@code _}, for the warning that
     * {@link #addReservedColumnNameWarning} adds once the query is parsed.
     * <p>
     * Column names starting with {@code _} are reserved for columns that {@code ES|QL} itself provides, like metadata fields
     * ({@code _index}, {@code _score}) or columns that commands add ({@code _fork}). A user-defined column with such a name can
     * clash with one of those, including ones added in later versions. Any user-defined name counts, including one that
     * assigns to an existing internal column, like {@code EVAL _score = ROUND(_score, 2)}.
     * <h4>Where the check happens</h4>
     * <ul>
     *     <li>
     *         Automatically, for every assignment {@code name = ...}: {@link #visitQualifiedName} and
     *         {@link #visitQualifiedNamePattern} check any name that is directly followed by {@code =} in its grammar rule
     *         (see {@link #isAssignmentTarget}). In the grammar, a {@code qualifiedName} or {@code qualifiedNamePattern} followed
     *         by {@code =} always defines a column: {@code EVAL}, {@code ROW}, {@code STATS ... BY}, {@code RENAME new = old},
     *         {@code ENRICH ... WITH new = field}, the targets of {@code RERANK}, {@code COMPLETION}, {@code DENSE_VECTOR} and
     *         the output prefixes of {@code URI_PARTS}, {@code USER_AGENT} etc. Other {@code =} in the grammar, like settings,
     *         named parameters or {@code LET}, have a plain {@code identifier} on the left.
     *     </li>
     *     <li>
     *         For an expression without a name, like {@code EVAL _x + 1}: its column is named after its text, which
     *         {@link #visitField} and {@link #visitGrouping} check when it starts with {@code _}.
     *     </li>
     *     <li>
     *         Explicitly, by calling this method, for column names that a command defines in another way: {@code RENAME old AS
     *         new}, {@code CHANGE_POINT ... AS type, pvalue}, the keys of {@code GROK} and {@code DISSECT} patterns, the
     *         {@code HIGHLIGHT} prefix and the {@code PROMQL} value column.
     *     </li>
     * </ul>
     * <h4>When adding a command</h4>
     * If the command lets users name an output column with {@code name = ...}, using {@code qualifiedName} or
     * {@code qualifiedNamePattern} in the grammar, nothing needs to be done. If it takes the name in any other way, call this
     * method where the name is parsed, with the source of where the user wrote it. Do not call it for default names that the
     * command picks when the user doesn't name the column (e.g. {@code RERANK}'s {@code _score}): those are internal columns,
     * and queries relying on the defaults must stay warning-free. In both cases, add a case to {@code ReservedColumnNameWarningTests}.
     */
    protected void warnIfReservedColumnName(Source source, String name) {
        if (name != null && name.startsWith("_") && source.source().getLineNumber() > 0) {
            reservedColumnNames.add(new ReservedColumnName(source.source().getLineNumber(), source.source().getColumnNumber(), name));
        }
    }

    /**
     * Whether {@code ctx} is directly followed by {@code =} in its parent rule, i.e. it is the name on the left of an assignment
     * like {@code EVAL name = ...}. See {@link #warnIfReservedColumnName}.
     */
    private static boolean isAssignmentTarget(ParserRuleContext ctx) {
        ParserRuleContext parent = ctx.getParent();
        if (parent == null || parent.children == null
        // These lists only hold names and commas, never an assignment. Skipping them avoids looking for the name among the
        // children of a list that can be long, like the columns of a KEEP, for every one of its names.
            || parent instanceof EsqlBaseParser.QualifiedNamePatternsContext
            || parent instanceof EsqlBaseParser.QualifiedNamesContext) {
            return false;
        }
        int index = parent.children.indexOf(ctx);
        return index >= 0
            && index + 1 < parent.children.size()
            && parent.children.get(index + 1) instanceof TerminalNode next
            && next.getSymbol().getType() == EsqlBaseParser.ASSIGN;
    }

    /**
     * Adds a single warning for all the column names starting with {@code _} that the query defines, if any: it points at the
     * first one and lists the others, rather than warning once per name, which could flood the response headers.
     */
    void addReservedColumnNameWarning() {
        if (reservedColumnNames.isEmpty()) {
            return;
        }
        List<ReservedColumnName> names = reservedColumnNames.stream()
            .distinct()
            .sorted(Comparator.comparingInt(ReservedColumnName::line).thenComparingInt(ReservedColumnName::column))
            .toList();
        ReservedColumnName first = names.getFirst();
        StringBuilder format = new StringBuilder(RESERVED_COLUMN_NAME_WARNING);
        List<Object> params = new ArrayList<>(List.of(first.line(), first.column(), first.name()));
        List<ReservedColumnName> others = names.subList(1, names.size());
        if (others.isEmpty() == false) {
            format.append("; other column names starting with [_]: ");
            int listed = Math.min(others.size(), MAX_LISTED_RESERVED_COLUMN_NAMES);
            for (int i = 0; i < listed; i++) {
                ReservedColumnName other = others.get(i);
                format.append(i == 0 ? "" : ", ").append("[{}] at line {}:{}");
                params.addAll(List.of(other.name(), other.line(), other.column()));
            }
            if (others.size() > listed) {
                format.append(" and [{}] more");
                params.add(others.size() - listed);
            }
        }
        HeaderWarning.addWarning(format.toString(), params.toArray());
    }

    protected static ParsingException qualifiersUnsupportedInPatterns(Source source, String qualifiedNamePattern) {
        return new ParsingException(source, "Qualified names are not supported in patterns, found [{}]", qualifiedNamePattern);
    }

    @Override
    public Literal visitBooleanValue(EsqlBaseParser.BooleanValueContext ctx) {
        Source source = source(ctx);
        return new Literal(source, ctx.TRUE() != null, DataType.BOOLEAN);
    }

    @Override
    public Literal visitDecimalValue(EsqlBaseParser.DecimalValueContext ctx) {
        Source source = source(ctx);
        String text = ctx.getText();

        try {
            return new Literal(source, StringUtils.parseDouble(text), DataType.DOUBLE);
        } catch (InvalidArgumentException iae) {
            throw new ParsingException(source, iae.getMessage());
        }
    }

    @Override
    public Literal visitIntegerValue(EsqlBaseParser.IntegerValueContext ctx) {
        Source source = source(ctx);
        String text = ctx.getText();
        Number number;

        try {
            number = stringToIntegral(text);
        } catch (InvalidArgumentException siae) {
            // if it's too large, then quietly try to parse as a float instead
            try {
                return new Literal(source, EsqlDataTypeConverter.stringToDouble(text), DataType.DOUBLE);
            } catch (InvalidArgumentException ignored) {}

            throw new ParsingException(source, siae.getMessage());
        }

        Object val;
        DataType type;
        if (number instanceof BigInteger bi) {
            val = asLongUnsigned(bi);
            type = DataType.UNSIGNED_LONG;
        } else if (number.intValue() == number.longValue()) { // try to downsize to int if possible (since that's the most common type)
            val = number.intValue();
            type = DataType.INTEGER;
        } else {
            val = number.longValue();
            type = DataType.LONG;
        }
        return new Literal(source, val, type);
    }

    @Override
    public Object visitNumericArrayLiteral(EsqlBaseParser.NumericArrayLiteralContext ctx) {
        Source source = source(ctx);
        List<Literal> numbers = visitList(this, ctx.numericValue(), Literal.class);
        if (numbers.stream().anyMatch(l -> l.dataType() == DataType.DOUBLE)) {
            return new Literal(source, mapNumbers(numbers, (no, dt) -> no.doubleValue()), DataType.DOUBLE);
        }
        if (numbers.stream().anyMatch(l -> l.dataType() == DataType.UNSIGNED_LONG)) {
            return new Literal(
                source,
                mapNumbers(
                    numbers,
                    (no, dt) -> dt == DataType.UNSIGNED_LONG ? no.longValue() : bigIntegerToUnsignedLong(BigInteger.valueOf(no.longValue()))
                ),
                DataType.UNSIGNED_LONG
            );
        }
        if (numbers.stream().anyMatch(l -> l.dataType() == DataType.LONG)) {
            return new Literal(source, mapNumbers(numbers, (no, dt) -> no.longValue()), DataType.LONG);
        }
        return new Literal(source, mapNumbers(numbers, (no, dt) -> no.intValue()), DataType.INTEGER);
    }

    private List<Object> mapNumbers(List<Literal> numbers, BiFunction<Number, DataType, Object> map) {
        return numbers.stream().map(l -> map.apply((Number) l.value(), l.dataType())).toList();
    }

    @Override
    public Object visitBooleanArrayLiteral(EsqlBaseParser.BooleanArrayLiteralContext ctx) {
        return visitArrayLiteral(ctx, ctx.booleanValue(), DataType.BOOLEAN);
    }

    @Override
    public Object visitStringArrayLiteral(EsqlBaseParser.StringArrayLiteralContext ctx) {
        return visitArrayLiteral(ctx, ctx.string(), DataType.KEYWORD);
    }

    private Object visitArrayLiteral(ParserRuleContext ctx, List<? extends ParserRuleContext> contexts, DataType dataType) {
        Source source = source(ctx);
        List<Literal> literals = visitList(this, contexts, Literal.class);
        return new Literal(source, literals.stream().map(Literal::value).toList(), dataType);
    }

    @Override
    public Literal visitNullLiteral(EsqlBaseParser.NullLiteralContext ctx) {
        Source source = source(ctx);
        return new Literal(source, null, DataType.NULL);
    }

    @Override
    public Literal visitStringLiteral(EsqlBaseParser.StringLiteralContext ctx) {
        return visitString(ctx.string());
    }

    @Override
    public Literal visitString(EsqlBaseParser.StringContext ctx) {
        Source source = source(ctx);
        return Literal.keyword(source, unquote(source));
    }

    @Override
    public UnresolvedAttribute visitQualifiedName(EsqlBaseParser.QualifiedNameContext ctx) {
        return visitQualifiedName(ctx, null);
    }

    public UnresolvedAttribute visitQualifiedName(EsqlBaseParser.QualifiedNameContext ctx, UnresolvedAttribute defaultValue) {
        if (ctx == null) {
            return defaultValue;
        }

        String name = visitFieldName(ctx.fieldName());
        String qualifier = ctx.qualifier != null ? ctx.qualifier.getText() : null;

        UnresolvedAttribute attribute = new UnresolvedAttribute(source(ctx), qualifier, name, null);
        if (isAssignmentTarget(ctx)) {
            warnIfReservedColumnName(attribute.source(), attribute.name());
        }
        return attribute;
    }

    @Override
    public String visitFieldName(EsqlBaseParser.FieldNameContext ctx) {
        List<Object> items = visitList(this, ctx.identifierOrParameter(), Object.class);
        List<String> strings = new ArrayList<>(items.size());
        for (Object item : items) {
            if (item instanceof String s) {
                strings.add(s);
            } else if (item instanceof Expression e) {
                strings.add(unresolvedAttributeNameInParam(ctx, e));
            }
        }
        return Strings.collectionToDelimitedString(strings, ".");
    }

    @Override
    public List<NamedExpression> visitQualifiedNamePatterns(EsqlBaseParser.QualifiedNamePatternsContext ctx) {
        return visitQualifiedNamePatterns(ctx, ne -> {});
    }

    protected List<NamedExpression> visitQualifiedNamePatterns(
        EsqlBaseParser.QualifiedNamePatternsContext ctx,
        Consumer<NamedExpression> checker
    ) {
        if (ctx == null) {
            return emptyList();
        }
        List<EsqlBaseParser.QualifiedNamePatternContext> identifiers = ctx.qualifiedNamePattern();
        List<NamedExpression> names = new ArrayList<>(identifiers.size());

        for (EsqlBaseParser.QualifiedNamePatternContext patternContext : identifiers) {
            names.add(visitQualifiedNamePattern(patternContext, checker));
        }

        return names;
    }

    protected NamedExpression visitQualifiedNamePattern(
        EsqlBaseParser.QualifiedNamePatternContext patternContext,
        Consumer<NamedExpression> checker
    ) {
        NamedExpression ne = visitQualifiedNamePattern(patternContext);
        checker.accept(ne);
        return ne;
    }

    @Override
    public NamedExpression visitQualifiedNamePattern(EsqlBaseParser.QualifiedNamePatternContext qualifiedCtx) {
        NamedExpression namePattern = qualifiedNamePattern(qualifiedCtx);
        // Only a plain name defines a column; RENAME and ENRICH reject wildcard patterns on the left of = themselves.
        if (namePattern instanceof UnresolvedAttribute name && isAssignmentTarget(qualifiedCtx)) {
            warnIfReservedColumnName(name.source(), name.name());
        }
        return namePattern;
    }

    private NamedExpression qualifiedNamePattern(EsqlBaseParser.QualifiedNamePatternContext qualifiedCtx) {
        if (qualifiedCtx == null) {
            return null;
        }

        String qualifier = qualifiedCtx.qualifier != null ? qualifiedCtx.qualifier.getText() : null;
        if (qualifier != null && qualifier.charAt(0) == '`') {
            throw new ParsingException(source(qualifiedCtx), "Quoted identifiers are not supported as qualifiers, found [{}]", qualifier);
        }
        EsqlBaseParser.FieldNamePatternContext unqualifiedCtx = qualifiedCtx.fieldNamePattern();

        var src = source(qualifiedCtx);
        StringBuilder patternString = new StringBuilder();
        StringBuilder nameString = new StringBuilder();
        var patterns = unqualifiedCtx.identifierPattern();

        // check special wildcard case
        if (patterns.size() == 1) {
            var idCtx = patterns.get(0);
            // Checking the whole pattern's text, not just an ID_PATTERN token, because after ON (e.g. HIGHLIGHT ON *)
            // the parser stays in EXPRESSION_MODE, where a bare `*` arrives as an identifier/ASTERISK token via
            // expressionModeIdentifierPattern rather than ID_PATTERN. Quoted identifiers keep their quote characters
            // in getText(), and parameters render as `?`/`??`-prefixed text, so neither can equal WILDCARD here.
            boolean unresolvedStar = idCtx.getText().equals(WILDCARD);
            if (unresolvedStar == false && (idCtx.parameter() != null || idCtx.doubleParameter() != null)) {
                Expression exp = resolveParamInIdentifierPosition(idCtx, src, unqualifiedCtx.getText());
                if (exp instanceof UnresolvedNamePattern up && WILDCARD.equals(up.name())) {
                    unresolvedStar = true;
                }
            }
            if (unresolvedStar) {
                if (qualifier != null) {
                    throw qualifiersUnsupportedInPatterns(src, qualifiedCtx.getText());
                }

                return new UnresolvedStar(src, null);
            }
        }

        boolean hasPattern = false;
        // Builds a list of either strings (which map verbatim) or Automatons which match any string
        List<Object> objects = new ArrayList<>(patterns.size());
        for (int i = 0, s = patterns.size(); i < s; i++) {
            if (i > 0) {
                patternString.append(".");
                nameString.append(".");
                objects.add(".");
            }

            String patternContext = "";
            EsqlBaseParser.IdentifierPatternContext pattern = patterns.get(i);
            if (pattern.ID_PATTERN() != null) {
                patternContext = pattern.ID_PATTERN().getText();
            } else if (pattern.expressionModeIdentifierPattern() != null) {
                patternContext = pattern.expressionModeIdentifierPattern().getText();
            } else if (pattern.parameter() != null || pattern.doubleParameter() != null) {
                Expression exp = resolveParamInIdentifierPosition(pattern, src, unqualifiedCtx.getText());
                if (exp instanceof UnresolvedAttribute ua) { // identifier provided in QueryParam is treated as unquoted string
                    String unquotedIdentifier = ua.name();
                    String quotedIdentifier = ParserUtils.quoteIdString(unquotedIdentifier);
                    patternString.append(quotedIdentifier);
                    objects.add(unquotedIdentifier);
                    nameString.append(unquotedIdentifier);
                    continue;
                } else if (exp instanceof UnresolvedNamePattern up) {
                    patternContext = up.name();
                }
            } else {
                throw new ParsingException(src, "Unsupported field name pattern [{}]", pattern);
            }
            if (patternContext.isEmpty()) { // empty pattern can happen with missing params
                continue;
            }
            // as this is one big string of fragments mashed together, break it manually into quoted vs unquoted
            // for readability reasons, do a first pass to break the string into fragments and then process each of them
            // to avoid doing a string allocation
            List<String> fragments = breakIntoFragments(patternContext);

            for (var fragment : fragments) {
                // unquoted fragment
                // a wildcard that matches can only appear in an unquoted section
                if (fragment.charAt(0) == '`' == false) {
                    patternString.append(fragment);
                    nameString.append(fragment);
                    // loop the string itself to extract any * and make them an automaton directly
                    // the code is somewhat messy but doesn't invoke the full blown Regex engine either
                    if (Regex.isSimpleMatchPattern(fragment)) {
                        hasPattern = true;
                        String str = fragment;
                        boolean keepGoing = false;
                        do {
                            int localIndex = str.indexOf('*');
                            // in case of match
                            if (localIndex != -1) {
                                keepGoing = true;
                                // copy any prefix string
                                if (localIndex > 0) {
                                    objects.add(str.substring(0, localIndex));
                                }
                                objects.add(Automata.makeAnyString());
                                localIndex++;
                                // trim the string
                                if (localIndex < str.length()) {
                                    str = str.substring(localIndex);
                                } else {
                                    keepGoing = false;
                                }
                            }
                            // no more matches, copy leftovers and end the loop
                            else {
                                keepGoing = false;
                                if (str.length() > 0) {
                                    objects.add(str);
                                }
                            }
                        } while (keepGoing);
                    } else {
                        objects.add(fragment);
                    }
                }
                // quoted - definitely no pattern
                else {
                    patternString.append(fragment);
                    var unquotedString = ParserUtils.unquoteIdString(fragment);
                    objects.add(unquotedString);
                    nameString.append(unquotedString);
                }
            }
        }

        NamedExpression result;
        // need to combine automaton
        if (hasPattern) {
            // add . as optional matching
            List<Automaton> list = new ArrayList<>(objects.size());
            StringBuilder glob = new StringBuilder();
            for (var o : objects) {
                if (o instanceof Automaton a) {
                    list.add(a);
                    glob.append('*');
                } else {
                    String literal = o.toString();
                    list.add(Automata.makeString(literal));
                    appendGlobLiteral(glob, literal);
                }
            }
            // use the fast run variant
            try {
                result = new UnresolvedNamePattern(
                    src,
                    new CharacterRunAutomaton(
                        Operations.determinize(Operations.concatenate(list), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT)
                    ),
                    patternString.toString(),
                    nameString.toString(),
                    glob.toString()
                );
            } catch (TooComplexToDeterminizeException e) {
                throw new ParsingException("Pattern was too complex to determinize", e);
            }

            if (qualifier != null) {
                throw qualifiersUnsupportedInPatterns(src, qualifiedCtx.getText());
            }
        } else {
            result = new UnresolvedAttribute(src, qualifier, Strings.collectionToDelimitedString(objects, ""), null);

            if (qualifier != null && qualifier.contains(WILDCARD)) {
                throw qualifiersUnsupportedInPatterns(src, qualifiedCtx.getText());
            }
        }
        return result;
    }

    /**
     * Appends {@code literal} to the glob, escaping {@code *} and {@code \\} so they match literally.
     * Used by unmapped_fields LOAD_ALL functionality.
     */
    private static void appendGlobLiteral(StringBuilder glob, String literal) {
        for (int i = 0; i < literal.length(); i++) {
            char c = literal.charAt(i);
            if (c == '*' || c == '\\') {
                glob.append('\\');
            }
            glob.append(c);
        }
    }

    static List<String> breakIntoFragments(String idPattern) {
        List<String> fragments = new ArrayList<>();
        char backtick = '`';
        boolean inQuotes = false;
        boolean keepGoing = true;
        int from = 0, offset = -1;

        do {
            offset = idPattern.indexOf(backtick, offset);
            String fragment = null;
            // unquoted fragment
            if (offset < 0) {
                keepGoing = false;
                // pick trailing string
                fragment = idPattern.substring(from);
            }
            // quoted fragment
            else {
                // if not in quotes
                // copy the string over
                // otherwise keep on going
                if (inQuotes == false) {
                    inQuotes = true;
                    if (offset != 0) {
                        fragment = idPattern.substring(from, offset);
                        from = offset;
                    }
                } // in quotes
                else {
                    // if double backtick keep on going
                    var ahead = offset + 1;
                    if (ahead < idPattern.length() && idPattern.charAt(ahead) == backtick) {
                        // move offset
                        offset = ahead;
                    }
                    // otherwise end the quote
                    else {
                        inQuotes = false;
                        // include the quote
                        offset++;
                        fragment = idPattern.substring(from, offset);
                        from = offset;
                    }
                }
                // keep moving the offset
                offset++;
            }
            if (fragment != null) {
                fragments.add(fragment);
            }
        } while (keepGoing && offset <= idPattern.length());
        return fragments;
    }

    @Override
    public Object visitQualifiedIntegerLiteral(EsqlBaseParser.QualifiedIntegerLiteralContext ctx) {
        Source source = source(ctx);
        Literal intLit = typedParsing(this, ctx.integerValue(), Literal.class);
        Number value = (Number) intLit.value();
        if (intLit.dataType() == DataType.UNSIGNED_LONG) {
            value = unsignedLongAsNumber(value.longValue());
        }
        String qualifier = ctx.UNQUOTED_IDENTIFIER().getText().toLowerCase(Locale.ROOT);

        try {
            TemporalAmount quantity = parseTemporalAmount(value, qualifier, source);
            return new Literal(source, quantity, quantity instanceof Duration ? TIME_DURATION : DATE_PERIOD);
        } catch (InvalidArgumentException | ArithmeticException e) {
            // the range varies by unit: Duration#ofMinutes(), #ofHours() will Math#multiplyExact() to reduce the unit to seconds;
            // and same for Period#ofWeeks()
            throw new ParsingException(source, "Number [{}] outside of [{}] range", ctx.integerValue().getText(), qualifier);
        }
    }

    @Override
    public Expression visitArithmeticUnary(EsqlBaseParser.ArithmeticUnaryContext ctx) {
        Expression expr = expression(ctx.operatorExpression());
        Source source = source(ctx);
        int type = ctx.operator.getType();

        // TODO we could handle this a bit better (like ES SQL does it) so that -(-(-123)) results in the -123 the Literal
        return type == EsqlBaseParser.MINUS ? new Neg(source, expr) : expr;
    }

    @Override
    public Expression visitArithmeticBinary(EsqlBaseParser.ArithmeticBinaryContext ctx) {
        Expression left = expression(ctx.left);
        Expression right = expression(ctx.right);
        Source source = source(ctx);
        int type = ctx.operator.getType();

        return switch (type) {
            case EsqlBaseParser.ASTERISK -> new Mul(source, left, right);
            case EsqlBaseParser.SLASH -> new Div(source, left, right);
            case EsqlBaseParser.PERCENT -> new Mod(source, left, right);
            case EsqlBaseParser.PLUS -> new Add(source, left, right, ConfigurationAware.CONFIGURATION_MARKER);
            case EsqlBaseParser.MINUS -> new Sub(source, left, right, ConfigurationAware.CONFIGURATION_MARKER);
            default -> throw new ParsingException(source, "Unknown arithmetic operator {}", source.text());
        };
    }

    @Override
    public Expression visitComparison(EsqlBaseParser.ComparisonContext ctx) {
        Expression left = expression(ctx.left);
        Expression right = expression(ctx.right);
        TerminalNode op = (TerminalNode) ctx.comparisonOperator().getChild(0);
        return buildComparison(source(ctx), left, right, op);
    }

    private Expression buildComparison(Source source, Expression left, Expression right, TerminalNode op) {
        ZoneId zoneId = DateUtils.UTC;

        return switch (op.getSymbol().getType()) {
            case EsqlBaseParser.EQ -> new Equals(source, left, right, zoneId);
            case EsqlBaseParser.CIEQ -> new InsensitiveEquals(source, left, right);
            case EsqlBaseParser.NEQ -> new Not(source, new Equals(source, left, right, zoneId));
            case EsqlBaseParser.LT -> new LessThan(source, left, right, zoneId);
            case EsqlBaseParser.LTE -> new LessThanOrEqual(source, left, right, zoneId);
            case EsqlBaseParser.GT -> new GreaterThan(source, left, right, zoneId);
            case EsqlBaseParser.GTE -> new GreaterThanOrEqual(source, left, right, zoneId);
            default -> throw new ParsingException(source, "Unknown comparison operator {}", op.getText());
        };
    }

    @Override
    public Not visitLogicalNot(EsqlBaseParser.LogicalNotContext ctx) {
        return new Not(source(ctx), expression(ctx.booleanExpression()));
    }

    @Override
    public Expression visitParenthesizedExpression(EsqlBaseParser.ParenthesizedExpressionContext ctx) {
        return expression(ctx.booleanExpression());
    }

    @Override
    public Expression visitOperatorExpressionDefault(EsqlBaseParser.OperatorExpressionDefaultContext ctx) {
        return expression(ctx.primaryExpression());
    }

    @Override
    public Expression visitDereference(EsqlBaseParser.DereferenceContext ctx) {
        EsqlBaseParser.QualifiedNameContext qualifiedName = ctx.qualifiedName();
        List<EsqlBaseParser.IdentifierOrParameterContext> parts = qualifiedName.fieldName().identifierOrParameter();
        if (qualifiedName.qualifier == null && parts.size() == 1 && parts.getFirst().doubleParameter() != null) {
            // A lone ??param is where one with the reserved value can stand for a field; anywhere else in a name it is an error
            Expression param = expression(parts.getFirst().doubleParameter());
            if (param instanceof AnyParam) {
                return param;
            }
            String name = unresolvedAttributeNameInParam(qualifiedName.fieldName(), param);
            return new UnresolvedAttribute(source(qualifiedName), null, name, null);
        }
        return visitQualifiedName(qualifiedName);
    }

    @Override
    public Expression visitFunctionExpression(EsqlBaseParser.FunctionExpressionContext ctx) {
        String name = visitFunctionName(ctx.functionName());
        List<Expression> args = new ArrayList<>();
        for (ParseTree child : ctx.children) {
            if (child instanceof EsqlBaseParser.BooleanExpressionContext boolCtx) {
                // Use typedParsing (not expression()) so that function arguments don't count as a
                // user-visible nesting level, preserving depth-counting semantics.
                args.add(typedParsing(this, boolCtx, Expression.class));
            } else if (child instanceof EsqlBaseParser.LambdaContext lambdaCtx) {
                args.add(visitLambda(lambdaCtx));
            }
        }
        if (ctx.mapExpression() != null) {
            MapExpression mapArg = visitMapExpression(ctx.mapExpression());
            args.add(mapArg);
        }
        if ("is_null".equals(EsqlFunctionRegistry.normalizeName(name))) {
            throw new ParsingException(
                source(ctx),
                "is_null function is not supported anymore, please use 'is null'/'is not null' predicates instead"
            );
        }
        if ("count".equals(EsqlFunctionRegistry.normalizeName(name))) {
            // to simplify the registration, handle in the parser the special count cases
            if (args.isEmpty() || ctx.ASTERISK() != null) {
                args = singletonList(Literal.keyword(source(ctx), "*"));
            }
        }
        return new UnresolvedFunction(source(ctx), name, args);
    }

    @Override
    public String visitFunctionName(EsqlBaseParser.FunctionNameContext ctx) {
        return functionName(ctx);
    }

    private String functionName(EsqlBaseParser.FunctionNameContext ctx) {
        /*
         * FIRST and LAST are valid function names AND tokens used in `NULLS LAST`.
         * So we have to have special handling for them here.
         */
        TerminalNode first = ctx.FIRST();
        if (first != null) {
            return first.getText();
        }
        TerminalNode last = ctx.LAST();
        if (last != null) {
            return last.getText();
        }
        return visitIdentifierOrParameter(ctx.identifierOrParameter());
    }

    @Override
    public Lambda visitLambda(EsqlBaseParser.LambdaContext ctx) {
        List<Expression> parametersAndBody = new ArrayList<>(ctx.identifier().size() + 1);
        for (EsqlBaseParser.IdentifierContext identifierCtx : ctx.identifier()) {
            parametersAndBody.add(new UnresolvedAttribute(source(identifierCtx), visitIdentifier(identifierCtx)));
        }
        parametersAndBody.add(expression(ctx.booleanExpression()));
        return new Lambda(source(ctx), parametersAndBody);
    }

    @Override
    public MapExpression visitMapExpression(EsqlBaseParser.MapExpressionContext ctx) {
        List<Expression> namedArgs = new ArrayList<>(ctx.entryExpression().size());
        List<String> names = new ArrayList<>(ctx.entryExpression().size());
        List<EsqlBaseParser.EntryExpressionContext> kvCtx = ctx.entryExpression();
        for (EsqlBaseParser.EntryExpressionContext entry : kvCtx) {
            EsqlBaseParser.StringContext stringCtx = entry.string();
            String key = unquote(stringCtx.QUOTED_STRING().getText()); // key is case-sensitive
            if (key.isBlank()) {
                throw new ParsingException(source(ctx), "Invalid named parameter [{}], empty key is not supported", entry.getText());
            }
            if (names.contains(key)) {
                throw new ParsingException(source(ctx), "Duplicated named parameters with the same name [{}] is not supported", key);
            }
            Expression value = expression(entry.value.constant() != null ? entry.value.constant() : entry.value.mapExpression());
            String entryText = entry.getText();
            if (value instanceof Literal l) {
                namedArgs.add(Literal.keyword(source(stringCtx), key));
                namedArgs.add(l);
                names.add(key);
            } else if (value instanceof MapExpression) {
                namedArgs.add(Literal.keyword(source(stringCtx), key));
                namedArgs.add(value);
            } else {
                throw new ParsingException(source(ctx), "Invalid named parameter [{}], only constant value is supported", entryText);
            }
        }
        return new MapExpression(source(ctx), namedArgs);
    }

    @Override
    public MapExpression visitCommandNamedParameters(EsqlBaseParser.CommandNamedParametersContext ctx) {
        return ctx == null || ctx.mapExpression() == null ? null : visitMapExpression(ctx.mapExpression());
    }

    @Override
    public String visitIdentifierOrParameter(EsqlBaseParser.IdentifierOrParameterContext ctx) {
        if (ctx.identifier() != null) {
            return visitIdentifier(ctx.identifier());
        }
        if (ctx.parameter() != null) {
            return unresolvedAttributeNameInParam(ctx.parameter(), expression(ctx.parameter()));
        }
        return unresolvedAttributeNameInParam(ctx.doubleParameter(), expression(ctx.doubleParameter()));
    }

    @Override
    public Expression visitInlineCast(EsqlBaseParser.InlineCastContext ctx) {
        return castToType(source(ctx), ctx.primaryExpression(), ctx.dataType());
    }

    private Expression castToType(Source source, ParseTree parseTree, EsqlBaseParser.DataTypeContext dataTypeCtx) {
        if (dataTypeCtx instanceof EsqlBaseParser.ToDataTypeContext toDataType) {
            String typeName = visitIdentifier(toDataType.identifier()).toLowerCase(Locale.ROOT);
            // counter and gauge are virtual cast targets — not real DataTypes.
            // Do not call expression(parseTree) here before the virtual-cast checks: regular casts fall through
            // below and would call expression() twice, turning deep inline cast chains (e.g. ::long::int repeated)
            // into O(n^2) work.
            if (DataType.COUNTER_CAST_NAME.equals(typeName)) {
                return new ToCounter(source, castOperand(parseTree));
            } else if (DataType.GAUGE_CAST_NAME.equals(typeName)) {
                return new ToGauge(source, castOperand(parseTree));
            }
        }
        DataType dataType = typedParsing(this, dataTypeCtx, DataType.class);
        var converterToFactory = EsqlDataTypeConverter.converterFunctionFactory(dataType);
        if (converterToFactory == null) {
            throw new ParsingException(source, "Unsupported conversion to type [{}]", dataType);
        }
        Expression expr = castOperand(parseTree);
        var convertFunction = converterToFactory.apply(source, expr, ConfigurationAware.CONFIGURATION_MARKER);
        if (Build.current().isSnapshot() == false && EsqlFunctionRegistry.isSnapshotOnly(convertFunction.getClass())) {
            throw new ParsingException(source, "Unsupported conversion to type [{}]", dataType);
        }
        return convertFunction;
    }

    /** The operand of a cast, where a parameter that stands for "Any" has nothing to be replaced with: it would have no type. */
    private Expression castOperand(ParseTree parseTree) {
        Expression operand = expression(parseTree);
        if (operand instanceof AnyParam any) {
            throw anyParamError(anyParamValue, any.source(), any.parameterText(), "in a cast");
        }
        return operand;
    }

    @Override
    public DataType visitToDataType(EsqlBaseParser.ToDataTypeContext ctx) {
        String typeName = visitIdentifier(ctx.identifier());
        DataType dataType = DataType.fromNameOrAlias(typeName);
        if (dataType == DataType.UNSUPPORTED || dataType.supportedVersion().supportedLocally() == false) {
            throw new ParsingException(source(ctx), "Unknown data type named [{}]", typeName);
        }
        return dataType;
    }

    @Override
    public Expression visitLogicalBinary(EsqlBaseParser.LogicalBinaryContext ctx) {
        int type = ctx.operator.getType();
        Source source = source(ctx);
        Expression left = expression(ctx.left);
        Expression right = expression(ctx.right);

        return type == EsqlBaseParser.AND ? new And(source, left, right) : new Or(source, left, right);
    }

    @Override
    public Expression visitLogicalIn(EsqlBaseParser.LogicalInContext ctx) {
        List<Expression> expressions = ctx.valueExpression().stream().map(this::expression).toList();
        Source source = source(ctx);
        Expression e = expressions.size() == 2
            ? new Equals(source, expressions.get(0), expressions.get(1))
            : new In(source, expressions.get(0), expressions.subList(1, expressions.size()));
        return ctx.NOT() == null ? e : new Not(source, e);
    }

    @Override
    public Object visitIsNull(EsqlBaseParser.IsNullContext ctx) {
        Expression exp = expression(ctx.valueExpression());
        Source source = source(ctx.valueExpression(), ctx);
        return ctx.NOT() != null ? new IsNotNull(source, exp) : new IsNull(source, exp);
    }

    private static String INVALID_WILDCARD = "invalid_wildcard";
    private static String INVALID_REGEX = "invalid_regex";

    @Override
    public Expression visitRlikeExpression(EsqlBaseParser.RlikeExpressionContext ctx) {
        return regexExpression(
            ctx,
            ctx.valueExpression(),
            ctx.primaryExpression(),
            ctx.NOT(),
            ctx.RLIKE().getText(),
            DeferredRegexExpression.Variant.RLIKE
        );
    }

    @Override
    public Expression visitLikeExpression(EsqlBaseParser.LikeExpressionContext ctx) {
        return regexExpression(
            ctx,
            ctx.valueExpression(),
            ctx.primaryExpression(),
            ctx.NOT(),
            ctx.LIKE().getText(),
            DeferredRegexExpression.Variant.LIKE
        );
    }

    /**
     * Shared builder for the single-value {@code LIKE}/{@code RLIKE} forms. A string literal known
     * at parse time is validated and turned into a concrete {@link WildcardLike}/{@link RLike}
     * immediately; a wrong-typed {@code ?param} is rejected here; any other constant expression
     * becomes an {@link DeferredRegexExpression} placeholder that the optimizer folds later.
     *
     * @param opText the operator keyword exactly as the user typed it, used only in parameter-type
     *               error messages; the fast-path message uses the canonical {@code variant} name.
     */
    private Expression regexExpression(
        ParserRuleContext ctx,
        EsqlBaseParser.ValueExpressionContext valueExpr,
        EsqlBaseParser.PrimaryExpressionContext patternCtx,
        TerminalNode not,
        String opText,
        DeferredRegexExpression.Variant variant
    ) {
        Source source = source(ctx);
        Expression left = expression(valueExpr);
        Expression right = expression(patternCtx);
        if (right instanceof AnyParam any) {
            throw anyParamError(anyParamValue, source, any.parameterText(), "as a pattern");
        }
        // Fast path: single-value string literal known at parse time → validate and build concrete pattern immediately
        if (right instanceof Literal lit && lit.dataType() == DataType.KEYWORD && (lit.value() instanceof List<?>) == false) {
            String patternString = BytesRefs.toString(lit.value());
            Expression regex = DeferredRegexExpression.buildRegexMatch(source, left, variant, patternString);
            return not == null ? regex : new Not(source, regex);
        }
        // For parameters (not inline literals), wrong types must be caught at parse time.
        // Inline literals like `12` in `WHERE field LIKE 12` are caught later by postOptimizationVerification.
        // MISSING_PARAMETER is excluded: it signals an unknown param whose error was already deferred.
        boolean isParam = patternCtx instanceof EsqlBaseParser.ConstantDefaultContext constCtx
            && constCtx.constant() instanceof EsqlBaseParser.InputParameterContext;
        if (isParam && right instanceof Literal lit && right != MISSING_PARAMETER) {
            String paramText = patternCtx.getText();
            if (lit.value() instanceof List<?>) {
                throw new ParsingException(
                    source,
                    "Invalid pattern parameter type for {} [{}]: expected string, found list",
                    opText,
                    paramText
                );
            }
            if (DataType.isString(lit.dataType()) == false) {
                throw new ParsingException(
                    source,
                    "Invalid pattern parameter type for {} [{}]: expected string, found {}",
                    opText,
                    paramText,
                    lit.dataType().typeName()
                );
            }
        }
        // Array literals (e.g. ["a*", "b*"]) are not valid scalar patterns; the list form uses parentheses: LIKE ("a*", "b*")
        if (right instanceof Literal lit && lit.value() instanceof List<?>) {
            throw new ParsingException(
                source,
                "Invalid pattern for {} {}: expected a scalar string, not a list; use {} (\"p1\", \"p2\") for multiple patterns",
                variant.name(),
                patternCtx.getText(),
                variant.name()
            );
        }
        // General constant expression: defer type/foldability checks and folding to the analysis phase
        DeferredRegexExpression regex = new DeferredRegexExpression(source, left, right, variant);
        return not == null ? regex : new Not(source, regex);
    }

    @Override
    public Expression visitLikeListExpression(EsqlBaseParser.LikeListExpressionContext ctx) {
        Source source = source(ctx);
        String opname = ctx.LIKE().getText();
        Expression left = expression(ctx.valueExpression());
        List<EsqlBaseParser.StringOrParameterContext> right = ctx.stringOrParameter();
        List<WildcardPattern> wildcardPatterns = right.stream()
            .map(x -> new WildcardPattern(stringFromStringOrParameter(source, opname, x, INVALID_WILDCARD)))
            .toList();
        // for now we will use the old WildcardLike function for one argument case to allow compatibility in mixed version deployments
        Expression e = wildcardPatterns.size() == 1
            ? new WildcardLike(source, left, wildcardPatterns.getFirst())
            : new WildcardLikeList(source, left, new WildcardPatternList(wildcardPatterns));
        return ctx.NOT() == null ? e : new Not(source, e);
    }

    @Override
    public Expression visitRlikeListExpression(EsqlBaseParser.RlikeListExpressionContext ctx) {
        Source source = source(ctx);
        String opname = ctx.RLIKE().getText();
        Expression left = expression(ctx.valueExpression());
        List<EsqlBaseParser.StringOrParameterContext> right = ctx.stringOrParameter();
        List<RLikePattern> rLikePatterns = right.stream()
            .map(x -> new RLikePattern(stringFromStringOrParameter(source, opname, x, INVALID_REGEX)))
            .toList();
        Expression e = rLikePatterns.size() == 1
            ? new RLike(source, left, rLikePatterns.getFirst())
            : new RLikeList(source, left, new RLikePatternList(rLikePatterns));
        return ctx.NOT() == null ? e : new Not(source, e);
    }

    /*
     * Special method to simplify handling of LIKE/RLIKE expressions.
     * Returns the pattern string given a "ctx" which holds a portion of a LIKE or RLIKE expression.
     * When ctx is a string constant the underlying string is returned.
     * When ctx is a parameter additional checks are done to ensure the parameter exists and refers to a string.
     * If the parameter exists and refers to a string, the string is returned.
     * Otherwise a designated "invalid" string is returned allowing parsing to proceed without
     *   throwing an exception to give the parser an opportunity to report multiple problems
     *   which are collected using context.params().addParsingError() and later combined
     *   and thrown by LogicalPlanBuilder.parse()
     */
    String stringFromStringOrParameter(
        Source expressionSource,
        String opname,
        EsqlBaseParser.StringOrParameterContext ctx,
        String invalid
    ) {
        EsqlBaseParser.StringContext sctx = ctx.string();
        if (sctx != null) {
            Literal lit = visitString(sctx);
            return BytesRefs.toString(lit.value());
        }
        EsqlBaseParser.ParameterContext pctx = ctx.parameter();
        if (pctx != null) {
            Source parameterSource = source(ctx);
            LikeQueryParam lqp = new LikeQueryParam(expressionSource, parameterSource, opname, pctx, invalid);
            if (lqp.isInvalidList()) {
                return invalid;
            }
            if (lqp.param != null) {
                return lqp.patternString();
            }
        }

        context.params()
            .addParsingError(
                new ParsingException(
                    expressionSource,
                    "Invalid pattern for {} [{}]: expected string literal or parameter",
                    opname,
                    expressionSource.text()
                )
            );
        return invalid;
    }

    private final class LikeQueryParam {
        Source expressionSource;        // e.g. field RLIKE (?p1, ?p2)
        Source parameterSource;         // e.g. ?p1
        String opname;                  // e.g. RLIKE
        String invalid;
        QueryParam param;

        LikeQueryParam(
            Source expressionSource,
            Source parameterSource,
            String opname,
            EsqlBaseParser.ParameterContext pctx,
            String invalid
        ) {
            this.expressionSource = expressionSource;
            this.parameterSource = parameterSource;
            this.opname = opname;
            this.invalid = invalid;
            if (pctx instanceof EsqlBaseParser.InputParamContext ipctx) {
                this.param = paramByToken(ipctx.PARAM());
            } else if (pctx instanceof EsqlBaseParser.InputNamedOrPositionalParamContext inopctx) {
                this.param = paramByNameOrPosition(inopctx.NAMED_OR_POSITIONAL_PARAM());
            } else {
                throw new ParsingException(expressionSource, "Unsupported parameter context");
            }
            if (context.params().isAny(param, anyParamValue)) {
                throw anyParamError(anyParamValue, expressionSource, parameterSource.text(), "as a pattern");
            }
        }

        boolean isInvalidList() {
            if (param != null && param.value() instanceof List<?> list) {
                context.params()
                    .addParsingError(
                        new ParsingException(
                            expressionSource,
                            "Invalid pattern parameter type for {} [{}]: expected string, found list",
                            opname,
                            parameterSource.text()
                        )
                    );
                return true;
            } else {
                return false;
            }
        }

        String patternString() {
            Expression exp = visitParam(parameterSource, param);
            if (exp != null && exp instanceof Literal lit) {

                // Normally we would let the analyzer handle this sort of type check but
                // we need to do it here because we're in the parser and one of the variations
                // of visitLikeExpression is expecting us to provide the string it needs
                // to construct a WildcardPattern or RLikePattern.
                //
                DataType type = lit.dataType();
                if (type == KEYWORD) {
                    return BytesRefs.toString(lit.value());
                }
                context.params()
                    .addParsingError(
                        new ParsingException(
                            expressionSource,
                            "Invalid pattern parameter type for {} [{}]: expected string, found {}",
                            opname,
                            parameterSource.text(),
                            type.typeName()
                        )
                    );
            }
            return invalid;
        }
    }

    @Override
    public Order visitOrderExpression(EsqlBaseParser.OrderExpressionContext ctx) {
        return new Order(
            source(ctx),
            expression(ctx.booleanExpression()),
            ctx.DESC() != null ? Order.OrderDirection.DESC : Order.OrderDirection.ASC,
            (ctx.NULLS() != null && ctx.LAST() != null || ctx.NULLS() == null && ctx.DESC() == null)
                ? Order.NullsPosition.LAST
                : Order.NullsPosition.FIRST
        );
    }

    @Override
    public Alias visitRenameClause(EsqlBaseParser.RenameClauseContext ctx) {
        Source src = source(ctx);
        NamedExpression newName = visitQualifiedNamePattern(ctx.newName);
        NamedExpression oldName = visitQualifiedNamePattern(ctx.oldName);
        if (newName instanceof UnresolvedNamePattern
            || oldName instanceof UnresolvedNamePattern
            || newName instanceof UnresolvedStar
            || oldName instanceof UnresolvedStar) {
            throw new ParsingException(src, "Using wildcards [*] in RENAME is not allowed [{}]", src.text());
        }
        assert newName instanceof UnresolvedAttribute && oldName instanceof UnresolvedAttribute;
        UnresolvedAttribute ua = (UnresolvedAttribute) newName;
        if (ua.qualifier() != null) {
            throw qualifiersUnsupportedInFieldDefinitions(src, ctx.newName.getText());
        }
        if (ctx.AS() != null) {
            // `new = old` is an assignment and already checked in visitQualifiedNamePattern, `old AS new` is not
            warnIfReservedColumnName(newName.source(), newName.name());
        }

        return new Alias(src, newName.name(), oldName);
    }

    /**
     * Resolves a parameter from an identifier-pattern segment to an {@link Expression}, enforcing
     * that it is not a bare constant or a defined-but-null value.
     * <p>
     * Three outcomes are possible without throwing:
     * <ul>
     *   <li>{@link #MISSING_PARAMETER} — the parameter is missing; a "Unknown query parameter"
     *       parsing error has already been recorded by {@link #paramByNameOrPosition} and the
     *       caller should skip the segment.</li>
     *   <li>{@link UnresolvedAttribute} or {@link UnresolvedNamePattern} — the happy path;
     *       the caller uses the resolved name or pattern.</li>
     *   <li>A regular null-literal for defined-but-null query params.
     *       Allowing this is a bug, but fixing it would break e.g. {@code RENAME foo AS ?bar}
     *       when {@code ?bar} is null.</li>
     * </ul>
     *
     * @param ctx          the single identifier-pattern segment that contains a {@code ?param} or {@code ??param}
     * @param src          source location used for error reporting
     * @param paramDisplay the display text of the enclosing qualified name, used in error messages
     */
    private Expression resolveParamInIdentifierPosition(EsqlBaseParser.IdentifierPatternContext ctx, Source src, String paramDisplay) {
        ParseTree paramCtx = ctx.parameter();
        ParseTree doubleParamsCtx = ctx.doubleParameter();
        Expression exp = expression(paramCtx != null ? paramCtx : doubleParamsCtx);
        if (exp instanceof AnyParam any) {
            throw anyParamError(anyParamValue, src, any.parameterText(), "as an identifier or pattern");
        }
        if (exp instanceof Literal lit) {
            if (lit.value() != null) {
                throw new ParsingException(
                    src,
                    "Query parameter [{}] with value [{}] declared as a constant, cannot be used as an identifier or pattern",
                    paramDisplay,
                    lit
                );
            }
        }
        return exp;
    }

    @Override
    public NamedExpression visitEnrichWithClause(EsqlBaseParser.EnrichWithClauseContext ctx) {
        Source src = source(ctx);
        NamedExpression enrichField = enrichFieldName(ctx.enrichField);
        NamedExpression newName = enrichFieldName(ctx.newName);
        return newName == null ? enrichField : new Alias(src, newName.name(), enrichField);
    }

    private NamedExpression enrichFieldName(EsqlBaseParser.QualifiedNamePatternContext ctx) {
        if (ctx != null && ctx.qualifier != null) {
            throw new ParsingException(
                source(ctx),
                "Using qualifiers in ENRICH WITH projections is not allowed, found [{}]",
                ctx.getText()
            );
        }

        return visitQualifiedNamePattern(ctx, ne -> {
            if (ne instanceof UnresolvedNamePattern || ne instanceof UnresolvedStar) {
                var src = ne.source();
                throw new ParsingException(src, "Using wildcards [*] in ENRICH WITH projections is not allowed, found [{}]", src.text());
            }
        });
    }

    @Override
    public Alias visitField(EsqlBaseParser.FieldContext ctx) {
        return visitField(ctx, source(ctx), true);
    }

    /**
     * @param unnamedDefinesColumn whether a field without a name defines a column named after its text, as it does in
     *                             {@code EVAL}, {@code ROW} and {@code STATS}, as opposed to naming an input, like the fields
     *                             {@code RERANK} works on; see {@link #warnIfReservedColumnName}
     */
    private Alias visitField(EsqlBaseParser.FieldContext ctx, Source source, boolean unnamedDefinesColumn) {
        UnresolvedAttribute id = visitQualifiedName(ctx.qualifiedName());
        if (id != null && id.qualifier() != null) {
            throw qualifiersUnsupportedInFieldDefinitions(source, ctx.qualifiedName().getText());
        }
        Expression value = expression(ctx.booleanExpression());
        String name = id == null ? source.text() : id.name();
        if (id == null && unnamedDefinesColumn) {
            warnIfReservedColumnName(source, name);
        }
        return new Alias(source, name, value);
    }

    @Override
    public List<Alias> visitFields(EsqlBaseParser.FieldsContext ctx) {
        return ctx != null ? visitList(this, ctx.field(), Alias.class) : new ArrayList<>();
    }

    /**
     * Like {@link #visitFields(EsqlBaseParser.FieldsContext)} for fields that are inputs of a command: one without a name
     * doesn't define a column, so a name starting with {@code _} isn't reported.
     */
    protected List<Alias> visitInputFields(EsqlBaseParser.FieldsContext ctx) {
        List<Alias> fields = new ArrayList<>();
        if (ctx != null) {
            for (EsqlBaseParser.FieldContext field : ctx.field()) {
                fields.add(visitField(field, source(field), false));
            }
        }
        return fields;
    }

    @Override
    public NamedExpression visitAggField(EsqlBaseParser.AggFieldContext ctx) {
        Source source = source(ctx);
        Alias field = visitField(ctx.field(), source, true);
        var filterExpression = ctx.booleanExpression();

        if (filterExpression != null) {
            Expression condition = expression(filterExpression);
            Expression child = field.child();
            // basic check as the filter can be specified only on a function (should be an aggregate but we can't determine that yet)
            if (field.child().anyMatch(Function.class::isInstance)) {
                field = field.replaceChild(new FilteredExpression(field.source(), child, condition));
            }
            // allow condition only per aggregated function
            else {
                throw new ParsingException(
                    condition.source(),
                    "WHERE clause allowed only for aggregate functions [{}]",
                    field.sourceText()
                );
            }
        }
        return field;
    }

    @Override
    public List<Alias> visitAggFields(EsqlBaseParser.AggFieldsContext ctx) {
        return ctx != null ? visitList(this, ctx.aggField(), Alias.class) : new ArrayList<>();
    }

    /**
     * Similar to {@link #visitFields(EsqlBaseParser.FieldsContext)} however avoids wrapping the expression
     * into an Alias.
     * <p>
     * An unnamed key that is a parameter with the reserved value that stands for a field ({@code BY ??g}) is dropped, as
     * "any group" is no group at all, as long as something else stays: an aggregate or another key. It would leave a
     * {@code STATS} that does nothing otherwise, so the key stays and is reported. A named key stays too, as it is a column
     * that the rest of the query can use. The {@code ?g} that stands for a value is not dropped either.
     * <p>
     * Dropping the key changes the shape of the result when the input has no rows: a {@code STATS} with a key gives no rows, and
     * without any key it gives the one row of a global aggregation ({@code c = 0} for a {@code COUNT}). That is what "any group"
     * means, as a {@code STATS} that has no group key at all.
     * <p>
     * The column of a dropped key isn't there for the commands after the {@code STATS}. A later use of the same parameter as a
     * field ({@code | SORT ??g}) is not told apart from any other use of an "Any" parameter where it can't be used, and is reported
     * as such. Telling them apart would need to know which keys each branch of a {@code FORK} or a subquery dropped.
     *
     * @param aggregateCount the number of aggregates of the command, which also stay as it is
     */
    public List<NamedExpression> visitGrouping(EsqlBaseParser.FieldsContext ctx, int aggregateCount) {
        List<NamedExpression> list;
        if (ctx != null) {
            var fields = ctx.field();
            list = new ArrayList<>(fields.size());
            // by identity, as equal keys are different entries, and so a wide BY is read in one pass
            Set<NamedExpression> droppable = Collections.newSetFromMap(new IdentityHashMap<>());
            for (EsqlBaseParser.FieldContext field : fields) {
                NamedExpression ne = null;
                UnresolvedAttribute id = visitQualifiedName(field.qualifiedName());
                Expression value = expression(field.booleanExpression());
                String name = null;
                boolean anyField = id == null && value instanceof AnyParam any && any.field();
                if (value instanceof AnyParam any && anyField == false) {
                    value = any.withReason(
                        id != null
                            ? "in a named BY key, as only an unnamed key can be dropped"
                            : "as a BY key that is a value, as only a key that is a field can be dropped"
                    );
                }
                if (id == null) {
                    // when no alias has been specified, see if the underling one can be reused
                    if (value instanceof Attribute a) {
                        ne = a;
                    } else {
                        name = source(field).text();
                        warnIfReservedColumnName(source(field), name);
                    }
                } else {
                    if (id.qualifier() != null) {
                        throw qualifiersUnsupportedInFieldDefinitions(source(field), field.qualifiedName().getText());
                    }
                    name = id.name();
                }
                // wrap when necessary - no alias and no underlying attribute
                if (ne == null) {
                    ne = new Alias(source(field), name, value);
                }
                list.add(ne);
                if (anyField) {
                    droppable.add(ne);
                }
            }
            if (aggregateCount > 0 || droppable.size() < list.size()) {
                list.removeIf(droppable::contains);
            } else {
                list.replaceAll(k -> {
                    if (droppable.contains(k) == false) {
                        return k;
                    }
                    Alias key = (Alias) k;
                    AnyParam any = (AnyParam) key.child();
                    return new Alias(
                        key.source(),
                        key.name(),
                        any.withReason("in a STATS that would have no aggregate and no other key without it")
                    );
                });
            }
        } else {
            list = new ArrayList<>();
        }
        return list;
    }

    @Override
    public Expression visitInputParam(EsqlBaseParser.InputParamContext ctx) {
        QueryParam param = paramByToken(ctx.PARAM());
        return visitParameter(ctx, param);
    }

    @Override
    public Expression visitInputNamedOrPositionalParam(EsqlBaseParser.InputNamedOrPositionalParamContext ctx) {
        QueryParam param = paramByNameOrPosition(ctx.NAMED_OR_POSITIONAL_PARAM());
        if (param == null) {
            return MISSING_PARAMETER;
        }
        return visitParameter(ctx, param);
    }

    private Expression visitParam(Source parameterSource, QueryParam param) {
        DataType type = param.type();
        var value = param.value();
        ParserUtils.ParamClassification classification = param.classification();
        // RequestXContent does not allow null value for identifier or pattern
        if (value != null && classification != VALUE) {
            if (classification == PATTERN) {
                // let visitQualifiedNamePattern create a real UnresolvedNamePattern with Automaton
                return new UnresolvedNamePattern(parameterSource, null, value.toString(), value.toString(), null);
            } else {
                return new UnresolvedAttribute(parameterSource, value.toString());
            }
        }
        if ((type == KEYWORD || type == TEXT)) {
            if (value instanceof String) {
                value = BytesRefs.toBytesRef(value);
            } else if (value instanceof List<?> list) {
                value = list.stream().map(v -> v instanceof String ? BytesRefs.toBytesRef(v) : v).toList();
            }
        }
        return new Literal(parameterSource, value, type);
    }

    QueryParam paramByToken(TerminalNode node) {
        if (node == null) {
            return null;
        }
        Token token = node.getSymbol();
        if (context.params().contains(token) == false) {
            throw new ParsingException(source(node), "Unexpected parameter");
        }
        return context.params().get(token);
    }

    QueryParam paramByNameOrPosition(TerminalNode node) {
        return paramByNameOrPosition(node, source(node), context.params());
    }

    public static QueryParam paramByNameOrPosition(TerminalNode node, Source nodeSource, QueryParams params) {
        if (node == null) {
            return null;
        }
        Token token = node.getSymbol();
        String nameOrPosition = nameOrPosition(token);
        if (nameOrPosition.isBlank()) {
            nameOrPosition = promqlNameOrPosition(token);
        }
        if (isInteger(nameOrPosition)) {
            int index = Integer.parseInt(nameOrPosition);
            if (params.get(index) == null) {
                String message = "";
                int np = params.size();
                if (np > 0) {
                    message = ", did you mean " + (np == 1 ? "position 1?" : "any position between 1 and " + np + "?");
                }
                params.addParsingError(new ParsingException(nodeSource, "No parameter is defined for position " + index + message));
            }
            return params.get(index);
        } else {
            if (params.contains(nameOrPosition) == false) {
                String message = "";
                List<String> potentialMatches = StringUtils.findSimilar(nameOrPosition, params.namedParams().keySet());
                if (potentialMatches.size() > 0) {
                    message = ", did you mean "
                        + (potentialMatches.size() == 1 ? "[" + potentialMatches.get(0) + "]?" : "any of " + potentialMatches + "?");
                }
                params.addParsingError(new ParsingException(nodeSource, "Unknown query parameter [" + nameOrPosition + "]" + message));
            }
            return params.get(nameOrPosition);
        }
    }

    String unresolvedAttributeNameInParam(ParserRuleContext ctx, Expression param) {
        String invalidParam = "Query parameter [{}]{}, cannot be used as an identifier";
        switch (param) {
            case Literal lit -> throw new ParsingException(
                source(ctx),
                invalidParam,
                ctx.getText(),
                lit.value() != null ? " with value [" + lit + "] declared as a constant" : " is null or undefined"
            );
            case UnresolvedNamePattern up -> throw new ParsingException(
                source(ctx),
                invalidParam,
                ctx.getText(),
                "[" + up.name() + "] declared as a pattern"
            );
            case AnyParam any -> throw anyParamError(anyParamValue, source(ctx), any.parameterText(), "as an identifier or pattern");
            case UnresolvedAttribute ua -> {
                if (ua.name() != null) {
                    return ua.name();
                } else { // this should not happen
                    throw new ParsingException(source(ctx), invalidParam, ctx.getText(), "[null]");
                }
            }
            default -> throw new ParsingException(source(ctx), invalidParam, ctx.getText(), "[null]");
        }
    }

    @Override
    public Expression visitInputDoubleParams(EsqlBaseParser.InputDoubleParamsContext ctx) {
        QueryParam param = paramByToken(ctx.DOUBLE_PARAMS());
        return visitDoubleParam(ctx, param);
    }

    @Override
    public Expression visitInputNamedOrPositionalDoubleParams(EsqlBaseParser.InputNamedOrPositionalDoubleParamsContext ctx) {
        QueryParam param = paramByNameOrPosition(ctx.NAMED_OR_POSITIONAL_DOUBLE_PARAMS());
        if (param == null) {
            // We could come here when a named or positional double param is undefined
            // return an UnresolvedAttribute with name=null instead of null,
            // so that ParsingException will be collected and thrown at the end of EsqlParser
            return new UnresolvedAttribute(source(ctx), "null");
        }
        return visitDoubleParam(ctx, param);
    }

    /**
     * Double parameter markers represent identifiers, e.g. field or function names. An {@code UnresolvedAttribute}
     * is returned regardless how the param is specified in the request.
     */
    private Expression visitDoubleParam(EsqlBaseParser.DoubleParameterContext ctx, QueryParam param) {
        if (context.params().isAny(param, anyParamValue)) {
            // Where it is not an expression, the code that reads the name of the identifier rejects it
            Source source = source(ctx);
            return anyParam(source, true);
        }
        if (param.classification() == PATTERN) {
            context.params.addParsingError(
                new ParsingException(
                    source(ctx),
                    "Query parameter [{}]{}, cannot be used as an identifier",
                    ctx.getText(),
                    "[" + param.name() + "] declared as a pattern"
                )
            );
        }
        if (param.value() == null) {
            context.params.addParsingError(new ParsingException(source(ctx), "Query parameter [{}] is null", ctx.getText()));
        }
        return new UnresolvedAttribute(source(ctx), String.valueOf(param.value()));
    }

    @Override
    public Expression visitMatchBooleanExpression(EsqlBaseParser.MatchBooleanExpressionContext ctx) {
        return new MatchOperator(source(ctx), expression(ctx.fieldExp), expression(ctx.matchQuery));
    }
}
