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
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.Build;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.MetadataCreateIndexService;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.dissect.DissectException;
import org.elasticsearch.dissect.DissectParser;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.useragent.api.UserAgentParsedInfo;
import org.elasticsearch.useragent.api.UserAgentParserRegistry;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.PlanSize;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.EmptyAttribute;
import org.elasticsearch.xpack.esql.core.expression.EntryExpression;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedMetadataAttributeExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedStar;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedTimestamp;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.FileMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.spi.ConfigKeyValidator;
import org.elasticsearch.xpack.esql.eql.EqlRequests;
import org.elasticsearch.xpack.esql.expression.AnyParam;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.UnresolvedNamePattern;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.BinaryLogic;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.InSubquery;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.MultiColumnInSubquery;
import org.elasticsearch.xpack.esql.into.IntoOptions;
import org.elasticsearch.xpack.esql.into.IntoOptions.Collisions;
import org.elasticsearch.xpack.esql.into.IntoOptions.Option;
import org.elasticsearch.xpack.esql.parser.promql.PromqlParserUtils;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.LetBinding;
import org.elasticsearch.xpack.esql.plan.QuerySetting;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.ChangePoint;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Describe;
import org.elasticsearch.xpack.esql.plan.logical.Dissect;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Explain;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Grok;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.InfoCommandPlanUtils;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Lookup;
import org.elasticsearch.xpack.esql.plan.logical.MMR;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.RegisteredDomain;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.SourceCommand;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesCollapse;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedIpLocation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedMetadata;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedSourceFunctionRelation;
import org.elasticsearch.xpack.esql.plan.logical.UriParts;
import org.elasticsearch.xpack.esql.plan.logical.UserAgent;
import org.elasticsearch.xpack.esql.plan.logical.fuse.Fuse;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.inference.InferencePlan;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinConfig;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinType;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.show.ShowInfo;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionArgument;
import org.elasticsearch.xpack.esql.sourcefunction.SourceFunctionInvocation;
import org.joni.exception.SyntaxException;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.SequencedMap;
import java.util.Set;

import static java.util.Collections.emptyList;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION;
import static org.elasticsearch.xpack.esql.core.util.StringUtils.WILDCARD;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.typedParsing;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.visitList;
import static org.elasticsearch.xpack.esql.plan.logical.Enrich.Mode;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand.BUCKETS;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand.DEFAULT_PROMQL_BUCKETS;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand.DEFAULT_PROMQL_INDEX_PATTERN;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand.END;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand.INDEX;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand.PROMQL_ALLOWED_PARAMS;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand.SCRAPE_INTERVAL;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand.START;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand.STEP;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand.TIME;

/**
 * Translates what we get back from Antlr into the data structures the rest of the planner steps will act on.  Generally speaking, things
 * which change the grammar will need to make changes here as well.
 * <p>
 * When a command lets users name its output columns, those names must be checked for the reserved {@code _} prefix. This happens
 * automatically for {@code name = ...}, but a name given in any other way, like {@code ... AS name} or inside a string, needs a
 * call to {@link #warnIfReservedColumnName}; see there.
 */
public class LogicalPlanBuilder extends ExpressionBuilder {
    /**
     * Maximum number of commands allowed per query
     */
    public static final int MAX_QUERY_DEPTH = 500;

    /**
     * Words lexed as keywords in {@code FROM} mode (see {@code lexer/From.g4}). A named subquery with one of these names
     * could be declared but never referenced, because {@code FROM <name>} would not parse.
     */
    private static final Set<String> FROM_MODE_KEYWORDS = Set.of("metadata", "with");

    private static final String HIGHLIGHT_PREFIX_KEYWORD = "prefix";
    private static final String INTO_INVALID_COLLISIONS_MESSAGE = "Invalid value [{}] for option [{}] in INTO, expected one of {}";
    private static final String DENSE_VECTOR_SUFFIX_KEYWORD = "suffix";

    public LogicalPlanBuilder(ParsingContext context) {
        super(context);
        this.planSize = PlanSize.unlimited();
    }

    private int queryDepth = 0;
    private boolean forkSeenInScope = false;
    private final PlanSize planSize;

    /** Commands seen so far in the main query and in all its subqueries, see {@link ParsingContext#maxCommandCount()} */
    private int commandCount = 0;

    protected EsqlStatement statement(ParseTree ctx) {
        EsqlStatement p = typedParsing(this, ctx, EsqlStatement.class);
        return p;
    }

    protected LogicalPlan plan(ParseTree ctx) {
        LogicalPlan p = ParserUtils.typedParsing(this, ctx, LogicalPlan.class);
        if (p instanceof Explain == false && p.anyMatch(logicalPlan -> logicalPlan instanceof Explain)) {
            throw new ParsingException(source(ctx), "EXPLAIN does not support downstream commands");
        }
        if (p instanceof Explain explain && explain.query().anyMatch(logicalPlan -> logicalPlan instanceof Explain)) {
            // TODO this one is never reached because the Parser fails to understand multiple round brackets
            throw new ParsingException(source(ctx), "EXPLAIN cannot be used inside another EXPLAIN command");
        }
        var errors = this.context.params().parsingErrors();
        if (errors.hasNext() == false) {
            return p;
        } else {
            throw ParsingException.combineParsingExceptions(errors);
        }
    }

    @Override
    public EsqlStatement visitStatements(EsqlBaseParser.StatementsContext ctx) {
        List<QuerySetting> settings = new ArrayList<>();
        for (EsqlBaseParser.SetCommandContext setCommandContext : ctx.setCommand()) {
            QuerySetting setting = visitSetCommand(setCommandContext);
            settings.add(setting);
            if (anyParamValue() != null && setting.name().equals(QuerySettings.PARAM_ANY_VALUE.name())) {
                applyAnyParamValueSetting(setting);
            }
        }

        List<LetBinding> letBindings = new ArrayList<>(ctx.letCommand().size());
        Set<String> seenNames = new HashSet<>();
        for (EsqlBaseParser.LetCommandContext letCommandContext : ctx.letCommand()) {
            LetBinding binding = visitLetCommand(letCommandContext);
            if (seenNames.add(binding.name()) == false) {
                throw new ParsingException(source(letCommandContext), "duplicate LET subquery name [{}]", binding.name());
            }
            letBindings.add(binding);
        }

        LogicalPlan query = visitSingleStatement(ctx.singleStatement());
        return new EsqlStatement(query, settings, letBindings);
    }

    /**
     * Makes a {@code SET param_any_value} the value of the statement's reserved parameter value, so the last one wins, as it does
     * when {@link QuerySettings#resolve} folds the settings. The value can come from a parameter: parameters in {@code SET} values are
     * never taken for the reserved value, so there is no dependency between the two.
     * A value of another type or an empty one is left as it is: the settings validation rejects it right after the parsing.
     */
    private void applyAnyParamValueSetting(QuerySetting setting) {
        // a list of strings is a keyword literal too
        if (setting.value() instanceof Literal literal
            && literal.dataType() == DataType.KEYWORD
            && literal.value() != null
            && literal.value() instanceof List<?> == false) {
            String value = BytesRefs.toString(literal.value());
            if (value.isEmpty() == false) {
                anyParamValue(value);
            }
        }
    }

    @Override
    public LetBinding visitLetCommand(EsqlBaseParser.LetCommandContext ctx) {
        return visitLetBinding(ctx.letBinding());
    }

    @Override
    public LetBinding visitLetBinding(EsqlBaseParser.LetBindingContext ctx) {
        Source source = source(ctx);
        String name = ctx.UNQUOTED_IDENTIFIER().getText();
        if (name.equals(name.toLowerCase(Locale.ROOT)) == false) {
            throw new ParsingException(source, "LET subquery name [{}] must be lowercase", name);
        }
        // Named subqueries are referenced through FROM, so the name must also be usable there as an index name
        MetadataCreateIndexService.validateIndexOrAliasName(
            name,
            (n, reason) -> new ParsingException(source, "LET subquery name [{}] {}", n, reason)
        );
        if (FROM_MODE_KEYWORDS.contains(name)) {
            throw new ParsingException(source, "LET subquery name [{}] is a reserved keyword in FROM", name);
        }
        LogicalPlan plan = visitSubquery(ctx.subquery());
        return new LetBinding(source, name, plan);
    }

    protected List<LogicalPlan> plans(List<? extends ParserRuleContext> ctxs) {
        return ParserUtils.visitList(this, ctxs, LogicalPlan.class);
    }

    @Override
    public LogicalPlan visitSingleStatement(EsqlBaseParser.SingleStatementContext ctx) {
        return plan(ctx.query());
    }

    @Override
    public QuerySetting visitSetCommand(EsqlBaseParser.SetCommandContext ctx) {
        return new QuerySetting(source(ctx), visitSetField(ctx.setField()));
    }

    @Override
    public Alias visitSetField(EsqlBaseParser.SetFieldContext ctx) {
        String name = visitIdentifier(ctx.identifier());
        Expression value;
        if (ctx.constant() != null) {
            value = expression(ctx.constant());
        } else {
            value = visitMapExpression(ctx.mapExpression());
        }
        return new Alias(source(ctx), name, value);
    }

    @Override
    public LogicalPlan visitCompositeQuery(EsqlBaseParser.CompositeQueryContext ctx) {
        queryDepth++;
        if (queryDepth > MAX_QUERY_DEPTH) {
            throw new ParsingException(
                "ES|QL statement exceeded the maximum query depth allowed ({}): [{}]",
                MAX_QUERY_DEPTH,
                ctx.getText()
            );
        }
        commandCount++;
        if (commandCount > context.maxCommandCount()) {
            throw new ParsingException(
                "ES|QL statement exceeded the maximum of [{}] commands allowed, including the commands in its subqueries",
                context.maxCommandCount()
            );
        }
        try {
            LogicalPlan input = plan(ctx.query());
            PlanFactory makePlan = typedParsing(this, ctx.processingCommand(), PlanFactory.class);
            return makePlan.apply(input);
        } finally {
            queryDepth--;
        }
    }

    @Override
    public PlanFactory visitEvalCommand(EsqlBaseParser.EvalCommandContext ctx) {
        return p -> new Eval(source(ctx), p, visitFields(ctx.fields()));
    }

    @Override
    public PlanFactory visitGrokCommand(EsqlBaseParser.GrokCommandContext ctx) {
        return p -> {
            Source source = source(ctx);
            FoldContext patternFoldContext = FoldContext.small(); /* TODO remove me */
            List<String> patterns = ctx.string()
                .stream()
                .map(stringContext -> BytesRefs.toString(visitString(stringContext).fold(patternFoldContext)))
                .toList();

            for (int i = 0; i < patterns.size(); i++) {
                String pattern = patterns.get(i);

                // Validate each pattern individually,
                // as multiple invalid patterns could be combined to form a valid one
                // see https://github.com/elastic/elasticsearch/issues/136750
                Grok.Parser patternParser;
                try {
                    patternParser = Grok.pattern(source, pattern);
                } catch (SyntaxException e) {
                    throw new ParsingException(source(ctx.string(i)), "Invalid GROK pattern [{}]: [{}]", pattern, e.getMessage());
                }
                for (Attribute extracted : patternParser.extractedFields()) {
                    warnIfReservedColumnName(source(ctx.string(i)), extracted.name());
                }
            }

            String combinePattern = org.elasticsearch.grok.Grok.combinePatterns(patterns);

            Grok.Parser grokParser = Grok.pattern(source, combinePattern);

            validateGrokPattern(source, grokParser, combinePattern, patterns);
            Grok result = new Grok(source(ctx), p, expression(ctx.primaryExpression()), grokParser);
            return result;
        };
    }

    private void validateGrokPattern(Source source, Grok.Parser grokParser, String pattern, List<String> originalPatterns) {
        Map<String, DataType> definedAttributes = new HashMap<>();
        for (Attribute field : grokParser.extractedFields()) {
            String name = field.name();
            DataType type = field.dataType();
            DataType prev = definedAttributes.put(name, type);
            if (prev != null) {
                if (originalPatterns.size() == 1) {
                    throw new ParsingException(
                        source,
                        "Invalid GROK pattern [{}]: the attribute [{}] is defined multiple times with different types",
                        originalPatterns.getFirst(),
                        name
                    );
                } else {
                    throw new ParsingException(
                        source,
                        "Invalid GROK patterns {}: the attribute [{}] is defined multiple times with different types",
                        originalPatterns,
                        name
                    );
                }
            }
        }
    }

    @Override
    public PlanFactory visitDissectCommand(EsqlBaseParser.DissectCommandContext ctx) {
        return p -> {
            String pattern = BytesRefs.toString(visitString(ctx.string()).fold(FoldContext.small() /* TODO remove me */));
            Map<String, Object> options = visitDissectCommandOptions(ctx.dissectCommandOptions());
            String appendSeparator = "";
            for (Map.Entry<String, Object> item : options.entrySet()) {
                if (item.getKey().equalsIgnoreCase("append_separator") == false) {
                    throw new ParsingException(source(ctx), "Invalid option for dissect: [{}]", item.getKey());
                }
                if (item.getValue() instanceof BytesRef == false) {
                    throw new ParsingException(
                        source(ctx),
                        "Invalid value for dissect append_separator: expected a string, but was [{}]",
                        item.getValue()
                    );
                }
                appendSeparator = BytesRefs.toString(item.getValue());
            }
            Source src = source(ctx);

            try {
                DissectParser parser = new DissectParser(pattern, appendSeparator);

                Set<String> referenceKeys = parser.referenceKeys();
                if (referenceKeys.isEmpty() == false) {
                    throw new ParsingException(
                        src,
                        "Reference keys not supported in dissect patterns: [%{*{}}]",
                        referenceKeys.iterator().next()
                    );
                }

                Dissect.Parser esqlDissectParser = new Dissect.Parser(pattern, appendSeparator, parser);
                List<Attribute> keys = esqlDissectParser.keyAttributes(src);
                for (Attribute key : keys) {
                    warnIfReservedColumnName(source(ctx.string()), key.name());
                }

                return new Dissect(src, p, expression(ctx.primaryExpression()), esqlDissectParser, keys);
            } catch (DissectException e) {
                throw new ParsingException(src, "Invalid pattern for dissect: [{}]", pattern);
            }
        };
    }

    @Override
    public PlanFactory visitNestedExpandCommand(EsqlBaseParser.NestedExpandCommandContext ctx) {
        UnresolvedAttribute field = visitQualifiedName(ctx.qualifiedName());
        Source src = source(ctx);
        return child -> new NestedExpand(src, child, field);
    }

    @Override
    public PlanFactory visitMvExpandCommand(EsqlBaseParser.MvExpandCommandContext ctx) {
        UnresolvedAttribute field = visitQualifiedName(ctx.qualifiedName());
        Source src = source(ctx);
        return child -> new MvExpand(src, child, field, new UnresolvedAttribute(src, field.qualifier(), field.name(), null));

    }

    @Override
    public Map<String, Object> visitDissectCommandOptions(EsqlBaseParser.DissectCommandOptionsContext ctx) {
        if (ctx == null) {
            return Map.of();
        }
        Map<String, Object> result = new HashMap<>();
        for (EsqlBaseParser.DissectCommandOptionContext option : ctx.dissectCommandOption()) {
            result.put(visitIdentifier(option.identifier()), expression(option.constant()).fold(FoldContext.small() /* TODO remove me */));
        }
        return result;
    }

    @Override
    public LogicalPlan visitRowCommand(EsqlBaseParser.RowCommandContext ctx) {
        return new Row(source(ctx), visitFields(ctx.fields()));
    }

    private LogicalPlan visitRelation(Source source, SourceCommand command, EsqlBaseParser.IndexPatternAndMetadataFieldsContext ctx) {
        List<EsqlBaseParser.IndexPatternOrSubqueryContext> ctxs = ctx == null ? null : ctx.indexPatternOrSubquery();
        List<EsqlBaseParser.IndexPatternContext> indexPatternsCtx = new ArrayList<>();
        List<EsqlBaseParser.SubqueryContext> subqueriesCtx = new ArrayList<>();
        List<EsqlBaseParser.SourceFunctionContext> sourceFunctionsCtx = new ArrayList<>();
        if (ctxs != null) {
            ctxs.forEach(c -> {
                if (c.indexPattern() != null) {
                    indexPatternsCtx.add(c.indexPattern());
                } else if (c.subquery() != null) {
                    subqueriesCtx.add(c.subquery());
                } else if (c.sourceFunction() != null) {
                    sourceFunctionsCtx.add(c.sourceFunction());
                } else {
                    // Named rather than trailing: a fourth alternative added to indexPatternOrSubquery would
                    // otherwise be filed here as a source function with a null context, and fail somewhere further
                    throw new IllegalStateException("unhandled source list entry in indexPatternOrSubquery");
                }
            });
        }
        // Collected, not resolved: the name is unknown to the parser and stays so. Each call becomes an
        // UnresolvedSourceFunctionRelation below, and SourceFunctionResolver binds it during analysis.
        List<SourceFunctionInvocation> sourceFunctionInvocations = new ArrayList<>(sourceFunctionsCtx.size());
        for (EsqlBaseParser.SourceFunctionContext sourceFunctionCtx : sourceFunctionsCtx) {
            sourceFunctionInvocations.add(sourceFunctionInvocation(sourceFunctionCtx));
        }
        IndexPattern table = new IndexPattern(source, visitIndexPattern(indexPatternsCtx));
        List<Subquery> subqueries = visitSubqueriesInFromCommand(subqueriesCtx);
        List<NamedExpression> metadataFields = visitMetadataFields(ctx.metadata());
        // Each call becomes its own leaf, carrying the METADATA names so a source function reads them exactly as a
        // pattern does. SourceFunctionResolver rewrites each into the relation that reads.
        List<LogicalPlan> sourceFunctions = new ArrayList<>(sourceFunctionInvocations.size());
        for (SourceFunctionInvocation call : sourceFunctionInvocations) {
            sourceFunctions.add(new UnresolvedSourceFunctionRelation(call.source(), call, metadataFields));
        }
        UnresolvedRelation unresolvedRelation = new UnresolvedRelation(source, table, false, metadataFields, null, command);
        if (subqueries.isEmpty() && sourceFunctions.isEmpty()) {
            if (metadataFields.isEmpty()) {
                return unresolvedRelation;
            }
            return new UnresolvedMetadata(source, unresolvedRelation, metadataFields);
        } else {
            // neither alternative source form is supported with time-series indices at the moment
            if (command == SourceCommand.TS) {
                // Both named where both are written, so a source list holding one of each does not send the user to
                // remove the subqueries and try again.
                String refused;
                if (subqueries.isEmpty()) {
                    refused = "Source functions";
                } else if (sourceFunctions.isEmpty()) {
                    refused = "Subqueries";
                } else {
                    refused = "Subqueries and source functions";
                }
                throw new ParsingException(source, refused + " are not supported in TS command");
            }

            List<LogicalPlan> sources = new ArrayList<>(subqueries.size() + sourceFunctions.size() + 1);
            if (table.indexPattern().isEmpty() == false) {
                sources.add(unresolvedRelation);
            }
            // Both kinds in the order they were WRITTEN, rather than all of one kind and then all of the other.
            // A union's output order is its children's order, so appending by kind would let whichever kind went
            // in first decide the column order of FROM f(..), (FROM idx) and FROM (FROM idx), f(..) alike. Two
            // subqueries already keep their written order, and a call beside one now does too. Patterns stay in
            // front of both: they merge into a single IndexPattern, so they have no individual position to sort by.
            List<LogicalPlan> written = new ArrayList<>(subqueries.size() + sourceFunctions.size());
            written.addAll(subqueries);
            written.addAll(sourceFunctions);
            written.sort(
                Comparator.comparingInt((LogicalPlan plan) -> plan.source().lineNumber())
                    .thenComparingInt(plan -> plan.source().columnNumber())
            );
            sources.addAll(written);

            LogicalPlan inner;
            if (sources.size() == 1) {
                LogicalPlan only = sources.get(0);
                // if there is only one child without metadata - return it directly, no need for UnionAll. Only a
                // Subquery is a wrapper worth unwrapping; a source-function leaf is already the source itself.
                inner = (only instanceof Subquery subquery && metadataFields.isEmpty()) ? subquery.plan() : only;
            } else {
                // the output of UnionAll is resolved by analyzer
                inner = new UnionAll(source(ctxs.getFirst(), ctxs.getLast()), sources, List.of());
            }

            if (metadataFields.isEmpty()) {
                return inner;
            }
            return new UnresolvedMetadata(source(ctxs.getFirst(), ctxs.getLast()), inner, metadataFields);
        }
    }

    /**
     * Reads one {@code NAME(...)} from a source list into a {@link SourceFunctionInvocation}.
     * <p>
     * The name is not looked up here, and nor are the arguments checked against any function's signature: this
     * builds the call and nothing else, as {@code ExpressionBuilder} leaves a scalar function unresolved for the
     * analyzer to bind. {@code SourceFunctionResolver} does all of it later, raising the unknown-name, shape and
     * per-function errors against the {@link Source} carried below, so the user still reads about their own
     * syntax at the position they wrote it.
     */
    private SourceFunctionInvocation sourceFunctionInvocation(EsqlBaseParser.SourceFunctionContext ctx) {
        Source source = source(ctx);
        // The '(' is part of the name token, which is how the lexer tells a call from an index pattern.
        String text = ctx.name.getText();
        String name = text.substring(0, text.length() - 1);
        List<SourceFunctionArgument> arguments = new ArrayList<>(ctx.sourceFunctionArgument().size());
        for (EsqlBaseParser.SourceFunctionArgumentContext argumentCtx : ctx.sourceFunctionArgument()) {
            arguments.add(sourceFunctionArgument(name, argumentCtx));
        }
        return new SourceFunctionInvocation(source, name, arguments);
    }

    /**
     * One positional argument: a {@code {...}} of named values, or a constant folded to its type and its value.
     * <p>
     * What kind of constant a particular position accepts is the function's signature's question, so
     * nothing is refused here for being the wrong type. A value parameter is already bound to a literal by the
     * time it arrives, which is why a request may pass a value it does not write into the query.
     */
    private SourceFunctionArgument sourceFunctionArgument(String function, EsqlBaseParser.SourceFunctionArgumentContext ctx) {
        Source source = source(ctx);
        if (ctx.mapExpression() != null) {
            return new SourceFunctionArgument.NamedValues(source, foldNamedValues(function, visitMapExpression(ctx.mapExpression()), ""));
        }
        if (ctx.constant() != null) {
            Expression value = expression(ctx.constant());
            // A parameter the request never bound arrives as MISSING_PARAMETER, a null literal, and is carried as
            // one: visitSingleStatement drains the recorded "Unknown query parameter" error as soon as the plan is
            // built, and nothing between here and there reads an argument's value, so that cause is what the user
            // reads. The payload needs its own skip for the same sentinel because foldNamedValues refuses a null
            // value on the spot, which would preempt the real cause; there is no such check in this position.
            // Not every alternative of the constant rule folds to a Literal, though: the rule admits a parameter,
            // and ExpressionBuilder#visitParam builds an UnresolvedNamePattern or an UnresolvedAttribute for one
            // whose request classified it as a pattern or an identifier. So a request can write this, and it is
            // refused against the argument rather than escaping as an IllegalStateException the REST layer turns
            // into a 500. The wording is the inverse of unresolvedAttributeNameInParam's, which refuses the
            // mirror fault where a name is wanted.
            if ((value instanceof Literal) == false) {
                String invalidParam = "Query parameter [{}]{}, cannot be used as a value";
                if (value instanceof UnresolvedNamePattern pattern) {
                    throw new ParsingException(source, invalidParam, ctx.getText(), " [" + pattern.name() + "] declared as a pattern");
                }
                if (value instanceof UnresolvedAttribute attribute) {
                    throw new ParsingException(
                        source,
                        invalidParam,
                        ctx.getText(),
                        " [" + attribute.name() + "] declared as an identifier"
                    );
                }
                throw new IllegalStateException("source function argument is not a constant: " + value);
            }
            Literal literal = (Literal) value;
            return new SourceFunctionArgument.Value(source, literal.dataType(), normalizeBytesRefs(literal.value()));
        }
        // Named rather than trailing, as the indexPatternOrSubquery loop above is: a third sourceFunctionArgument
        // alternative would otherwise fold as a constant with a null context and fail as an NPE naming nothing.
        throw new IllegalStateException("unhandled source function argument");
    }

    /**
     * The value types a payload may carry. A payload folds to the same plain map an XContent parse of the
     * equivalent JSON would produce, so it is confined to the types such a parse could have produced. ES|QL's
     * {@code constant} rule is wider than that: {@code 1 day} yields a {@link java.time.Period}, which no JSON
     * parse produces and which normalizing would have to invent a value for. An integer past
     * {@link Long#MAX_VALUE} is held as {@code UNSIGNED_LONG}, and that one is recoverable -- {@code
     * foldOptionLiterals} below un-biases exactly this case with {@code NumericUtils.unsignedLongAsBigInteger}
     * -- so it is refused for a different reason: it would arrive as a {@code BigInteger}, and nothing that
     * validates a payload downstream reads one. The list is a whitelist so that anything outside it is refused,
     * and so that whatever validates a payload later can rely on the set rather than re-deriving it.
     */
    private static final Set<DataType> SOURCE_FUNCTION_VALUE_TYPES = Set.of(
        DataType.KEYWORD,
        DataType.TEXT,
        DataType.INTEGER,
        DataType.LONG,
        DataType.DOUBLE,
        DataType.BOOLEAN
    );

    /**
     * Folds a source function's payload to the plain nested map its function validates.
     * <p>
     * A value is a constant of one of {@link #SOURCE_FUNCTION_VALUE_TYPES} or a nested map, and
     * nothing else: a payload may nest, and it is read while the plan is built, so there is
     * nothing an expression in it could be evaluated against. {@link BytesRef} normalizes to
     * {@link String}, inside a list as well as at top level, so the folded map has the shape an XContent
     * parse of the same JSON would produce. Every level is unmodifiable, including the nested ones.
     *
     * @param path the dotted keys already descended through, so a diagnostic deep in a nested payload names
     *             the key the user has to find rather than only its last segment
     */
    private static Map<String, Object> foldNamedValues(String functionName, MapExpression payload, String path) {
        Map<String, Object> folded = new LinkedHashMap<>();
        for (EntryExpression entry : payload.entryExpressions()) {
            // visitMapExpression built every key as a keyword Literal out of the QUOTED_STRING the grammar
            // demanded, so anything else here is a broken invariant rather than something a query can write.
            if ((entry.key() instanceof Literal) == false) {
                throw new IllegalStateException("named-values key is not a literal: " + entry.key());
            }
            Literal keyLiteral = (Literal) entry.key();
            String key = BytesRefs.toString(keyLiteral.value());
            // A parameter the request never bound. Skipped rather than reported, because its "Unknown query
            // parameter" error is already recorded and is the one the user needs; reporting it here as a null
            // value would preempt that with the wrong cause. Same guard, same reason, as visitFillNullCommand.
            if (entry.value() == MISSING_PARAMETER) {
                continue;
            }
            // Diagnostics are raised against the KEY's source: a value that came from a parameter carries
            // Source.EMPTY, which would report line -1:-1 and point the user at nothing.
            Object value = foldNamedValue(functionName, path + key, keyLiteral.source(), entry.value());
            if (folded.put(key, value) != null) {
                // visitMapExpression refuses a repeated key only when the FIRST occurrence had a scalar
                // value -- it never records a key whose value was a nested map -- so
                // {"a": {..}, "a": {..}} arrives here with both entries, and is refused here rather than
                // silently keeping the last one.
                throw new ParsingException(keyLiteral.source(), "[{}] sets [{}] more than once", functionName, path + key);
            }
        }
        return Collections.unmodifiableMap(folded);
    }

    private static Object foldNamedValue(String functionName, String path, Source keySource, Expression value) {
        if (value instanceof MapExpression nested) {
            return foldNamedValues(functionName, nested, path + ".");
        }
        // visitMapExpression admits a nested map or a constant and refuses everything else, so a Literal
        // is all that is left here.
        if ((value instanceof Literal) == false) {
            throw new IllegalStateException("named value is neither a nested map nor a constant: " + value);
        }
        Literal literal = (Literal) value;
        if (literal.value() == null) {
            throw new ParsingException(keySource, "[{}] sets [{}] to null", functionName, path);
        }
        if (SOURCE_FUNCTION_VALUE_TYPES.contains(literal.dataType()) == false) {
            throw new ParsingException(
                keySource,
                "[{}] cannot set [{}] to a value of type [{}]",
                functionName,
                path,
                literal.dataType().typeName()
            );
        }
        return normalizeBytesRefs(literal.value());
    }

    /** {@link BytesRef} to {@link String}, through a list, leaving every other value as it was. */
    private static Object normalizeBytesRefs(Object value) {
        if (value instanceof BytesRef bytesRef) {
            return BytesRefs.toString(bytesRef);
        }
        if (value instanceof List<?> list) {
            List<Object> normalized = new ArrayList<>(list.size());
            for (Object element : list) {
                normalized.add(element == null ? null : normalizeBytesRefs(element));
            }
            return Collections.unmodifiableList(normalized);
        }
        return value;
    }

    private List<Subquery> visitSubqueriesInFromCommand(List<EsqlBaseParser.SubqueryContext> ctxs) {
        if (EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled() == false) {
            return List.of();
        }
        if (ctxs == null) {
            return List.of();
        }
        List<Subquery> subqueries = new ArrayList<>();
        for (EsqlBaseParser.SubqueryContext ctx : ctxs) {
            LogicalPlan plan = visitSubquery(ctx);
            subqueries.add(new Subquery(source(ctx), plan));
        }
        return subqueries;
    }

    @Override
    public LogicalPlan visitSubquery(EsqlBaseParser.SubqueryContext ctx) {
        // Subquery commands are parsed as a flat list rather than through visitCompositeQuery, so the limits are enforced here.
        commandCount += ctx.processingCommand().size();
        if (commandCount > context.maxCommandCount()) {
            throw new ParsingException(
                source(ctx),
                "ES|QL statement exceeded the maximum of [{}] commands allowed, including the commands in its subqueries",
                context.maxCommandCount()
            );
        }
        boolean forkSeenInEnclosingScope = forkSeenInScope;
        forkSeenInScope = false;
        LogicalPlan plan = visitSubquerySourceCommand(ctx.subquerySourceCommand());
        List<PlanFactory> processingCommands = visitList(this, ctx.processingCommand(), PlanFactory.class);
        for (PlanFactory processingCommand : processingCommands) {
            plan = processingCommand.apply(plan);
        }
        forkSeenInScope = forkSeenInEnclosingScope;
        plan.forEachDown(Into.class, into -> { throw new ParsingException(into.source(), "INTO must be the last command of the query"); });
        return plan;
    }

    @Override
    public LogicalPlan visitSubquerySourceCommand(EsqlBaseParser.SubquerySourceCommandContext ctx) {
        if (ctx.fromCommand() != null) {
            return visitFromCommand(ctx.fromCommand());
        } else if (ctx.timeSeriesCommand() != null) {
            return visitTimeSeriesCommand(ctx.timeSeriesCommand());
        } else if (ctx.eqlCommand() != null) {
            // EQL is a first-class source command: legal wherever FROM is, including subquery source
            // position (FROM (EQL ...)). The same subquery rule also feeds visitLogicalInSubquery, so with
            // the IN_SUBQUERY_EQL_LP lexer rule this enables WHERE x IN (EQL ...) too. Delegated execution
            // rides the coordinator (see UnresolvedEqlRelation).
            return visitEqlCommand(ctx.eqlCommand());
        } else if (ctx.rowCommand() != null) {
            return visitRowCommand(ctx.rowCommand());
        } else {
            throw new IllegalStateException("Unexpected subquery source command: " + ctx.getText());
        }
    }

    @Override
    public Expression visitLogicalInSubquery(EsqlBaseParser.LogicalInSubqueryContext ctx) {
        Expression value = expression(ctx.valueExpression());
        LogicalPlan subqueryPlan = visitSubquery(ctx.subquery());
        Source source = source(ctx);
        // InSubquery is a special expression, it has a LogicalPlan as an attribute.
        Expression e = new InSubquery(source, value, subqueryPlan);
        return ctx.NOT() == null ? e : new Not(source, e);
    }

    @Override
    public Expression visitLogicalInMultiColumnSubquery(EsqlBaseParser.LogicalInMultiColumnSubqueryContext ctx) {
        List<Expression> values = ctx.valueExpression().stream().map(this::expression).toList();
        LogicalPlan subqueryPlan = visitSubquery(ctx.subquery());
        Source source = source(ctx);
        Expression e = new MultiColumnInSubquery(source, values, subqueryPlan);
        return ctx.NOT() == null ? e : new Not(source, e);
    }

    @Override
    public LogicalPlan visitFromCommand(EsqlBaseParser.FromCommandContext ctx) {
        return visitRelation(source(ctx), SourceCommand.FROM, ctx.indexPatternAndMetadataFields());
    }

    @Override
    public PlanFactory visitDedupCommand(EsqlBaseParser.DedupCommandContext ctx) {
        Source source = source(ctx);
        return input -> new Dedup(source, input);
    }

    @Override
    public PlanFactory visitIntoCommand(EsqlBaseParser.IntoCommandContext ctx) {
        Source source = source(ctx);
        Source destinationSource = source(ctx.indexPattern());
        String destination = visitIndexPattern(List.of(ctx.indexPattern()));
        if (destination.contains(WILDCARD)) {
            throw new ParsingException(destinationSource, "invalid index pattern [{}], * is not allowed in INTO", destination);
        }
        if (RemoteClusterAware.splitIndexName(destination).clusterAlias() != null) {
            throw new ParsingException(
                destinationSource,
                "invalid index pattern [{}], remote clusters are not supported with INTO",
                destination
            );
        }
        if (destination.contains(IndexNameExpressionResolver.SelectorResolver.SELECTOR_SEPARATOR)) {
            throw new ParsingException(
                destinationSource,
                "invalid index pattern [{}], index pattern selectors are not supported in INTO",
                destination
            );
        }
        IntoOptions options = intoOptions(source, visitCommandNamedParameters(ctx.commandNamedParameters()));
        return input -> new Into(source, input, destination, options);
    }

    /** Option names are case-insensitive, so they are lowercased before lookup. */
    private static IntoOptions intoOptions(Source source, @Nullable MapExpression optionsExpression) {
        if (optionsExpression == null) {
            return IntoOptions.DEFAULT;
        }
        Map<String, Expression> optionExpressionsByName = new LinkedHashMap<>();
        // Lowercased name -> name as written, so an unknown option is reported the way the user typed it
        Map<String, String> writtenNames = new LinkedHashMap<>();
        // The entries, not the folded map: it keeps only the last value of a name, which would hide an invalid one before it
        for (EntryExpression entry : optionsExpression.entryExpressions()) {
            if (entry.key() instanceof Literal key) {
                String written = BytesRefs.toString(key.value());
                String name = written.toLowerCase(Locale.ROOT);
                if (optionExpressionsByName.put(name, entry.value()) != null) {
                    throw new ParsingException(entry.value().source(), "Duplicate option [{}] in INTO", name);
                }
                writtenNames.put(name, written);
            } else {
                throw new ParsingException(entry.key().source(), "Option names must be literals in INTO");
            }
        }

        boolean refresh = booleanOption(optionExpressionsByName, Option.REFRESH, IntoOptions.DEFAULT.refresh());
        boolean keepGoing = booleanOption(optionExpressionsByName, Option.KEEP_GOING, IntoOptions.DEFAULT.keepGoing());

        Collisions collisions = IntoOptions.DEFAULT.collisions();
        Expression collisionsExpr = optionExpressionsByName.remove(Option.COLLISIONS.optionName());
        if (collisionsExpr != null) {
            collisions = intoCollisions(collisionsExpr);
        }

        if (optionExpressionsByName.isEmpty() == false) {
            throw new ParsingException(
                source,
                "Invalid option{} {} in INTO, expected one of {}",
                optionExpressionsByName.size() > 1 ? "s" : "",
                optionExpressionsByName.keySet().stream().map(writtenNames::get).toList(),
                Option.NAMES
            );
        }
        return IntoOptions.builder().refresh(refresh).keepGoing(keepGoing).collisions(collisions).build();
    }

    /** Removes {@code name} from {@code optionExpressionsByName}, so that whatever remains afterwards is an unknown option. */
    private static boolean booleanOption(Map<String, Expression> optionExpressionsByName, Option option, boolean defaultValue) {
        Expression expression = optionExpressionsByName.remove(option.optionName());
        if (expression == null) {
            return defaultValue;
        }
        if (expression instanceof Literal lit && lit.value() instanceof Boolean value) {
            return value;
        }
        throw new ParsingException(expression.source(), "Option [{}] must be a boolean literal", option.optionName());
    }

    private static Collisions intoCollisions(Expression value) {
        String option = Option.COLLISIONS.optionName();
        if (value instanceof Literal lit && DataType.isString(lit.dataType()) && lit.value() != null) {
            String text = BytesRefs.toString(lit.value());
            return Collisions.parse(text)
                .orElseThrow(() -> new ParsingException(value.source(), INTO_INVALID_COLLISIONS_MESSAGE, text, option, Collisions.NAMES));
        }
        throw new ParsingException(value.source(), "Option [{}] must be one of {}", option, Collisions.NAMES);
    }

    @Override
    public PlanFactory visitFillNullCommand(EsqlBaseParser.FillNullCommandContext ctx) {
        var source = source(ctx);
        EsqlBaseParser.FillNullValueContext valueCtx = ctx.fillNullValue();
        final Expression fillValue;
        // DEFAULT -> type-appropriate default (represented as a null fill value); NULL -> explicit no-op.
        if (valueCtx.DEFAULT() != null) {
            fillValue = null;
        } else if (valueCtx.NULL() != null) {
            fillValue = new Literal(source(valueCtx), null, DataType.NULL);
        } else {
            fillValue = expression(valueCtx);
            // Only the NULL keyword is the explicit no-op: a null-bound ?param would otherwise be indistinguishable from it. A missing
            // param is skipped because its "Unknown query parameter" error is already recorded.
            if (valueCtx.parameter() != null && fillValue instanceof Literal lit && lit.value() == null && fillValue != MISSING_PARAMETER) {
                throw new ParsingException(
                    source(valueCtx),
                    "Query parameter [{}] is null, cannot be used as a FILLNULL value; use FILLNULL NULL to leave nulls unchanged",
                    valueCtx.getText()
                );
            }
        }

        final Holder<Boolean> hasSeenStar = new Holder<>(false);
        List<NamedExpression> patterns = visitQualifiedNamePatterns(ctx.qualifiedNamePatterns(), ne -> {
            if (ne instanceof UnresolvedStar) {
                hasSeenStar.set(Boolean.TRUE);
            }
        });
        // `*` sweeps up every user column. A co-listed name/pattern is kept, not discarded: it still has to resolve (so a
        // typo is an error), it is still requested from field-caps, and it can name something `*` does not cover.
        boolean allColumns = hasSeenStar.get();
        List<NamedExpression> targetFields = allColumns
            ? patterns.stream().filter(ne -> ne instanceof UnresolvedStar == false).toList()
            : patterns;
        return input -> new FillNull(source, input, fillValue, targetFields, allColumns);
    }

    @Override
    public PlanFactory visitUriPartsCommand(EsqlBaseParser.UriPartsCommandContext ctx) {
        Source source = source(ctx);

        Attribute outputPrefix = visitQualifiedName(ctx.qualifiedName());
        if (outputPrefix == null) {
            throw new ParsingException(source, "URI_PARTS command requires an output field prefix");
        }

        Expression input = expression(ctx.primaryExpression());
        if (input == null) {
            throw new ParsingException(source, "URI_PARTS command requires an input expression");
        }

        return child -> UriParts.createInitialInstance(source, child, input, outputPrefix);
    }

    @Override
    public PlanFactory visitRegisteredDomainCommand(EsqlBaseParser.RegisteredDomainCommandContext ctx) {
        Source source = source(ctx);

        Attribute outputPrefix = visitQualifiedName(ctx.qualifiedName());
        if (outputPrefix == null) {
            throw new ParsingException(source, "REGISTERED_DOMAIN command requires an output field prefix");
        }

        Expression input = expression(ctx.primaryExpression());
        if (input == null) {
            throw new ParsingException(source, "REGISTERED_DOMAIN command requires an input expression");
        }

        return child -> RegisteredDomain.createInitialInstance(source, child, input, outputPrefix);
    }

    @Override
    public PlanFactory visitUserAgentCommand(EsqlBaseParser.UserAgentCommandContext ctx) {
        Source source = source(ctx);

        Attribute outputPrefix = visitQualifiedName(ctx.qualifiedName());
        if (outputPrefix == null) {
            throw new ParsingException(source, "USER_AGENT command requires an output field prefix");
        }

        Expression input = expression(ctx.primaryExpression());
        if (input == null) {
            throw new ParsingException(source, "USER_AGENT command requires an input expression");
        }

        return applyUserAgentOptions(source, input, outputPrefix, ctx.commandNamedParameters());
    }

    private PlanFactory applyUserAgentOptions(
        Source source,
        Expression input,
        Attribute outputPrefix,
        EsqlBaseParser.CommandNamedParametersContext ctx
    ) {
        MapExpression optionsExpression = ctx == null ? null : visitCommandNamedParameters(ctx);

        String regexFile = UserAgentParserRegistry.DEFAULT_PARSER_NAME;
        boolean extractDeviceType = false;
        List<String> properties = List.of("name", "version", "os", "device");

        if (optionsExpression != null) {
            Map<String, Expression> optionsMap = optionsExpression.keyFoldedMap();

            Expression regexFileExpr = optionsMap.remove("regex_file");
            if (regexFileExpr != null) {
                if (regexFileExpr instanceof Literal lit && DataType.isString(lit.dataType())) {
                    regexFile = BytesRefs.toString(lit.value());
                } else {
                    throw new ParsingException(regexFileExpr.source(), "Option [regex_file] must be a string literal");
                }
            }

            Expression extractDeviceTypeExpr = optionsMap.remove("extract_device_type");
            if (extractDeviceTypeExpr != null) {
                if (extractDeviceTypeExpr instanceof Literal lit && lit.dataType() == DataType.BOOLEAN) {
                    extractDeviceType = (Boolean) lit.value();
                } else {
                    throw new ParsingException(extractDeviceTypeExpr.source(), "Option [extract_device_type] must be a boolean literal");
                }
            }

            Expression propertiesExpr = optionsMap.remove("properties");
            if (propertiesExpr != null) {
                if (propertiesExpr instanceof Literal propLit && propLit.value() instanceof List<?> propList) {
                    properties = new ArrayList<>();
                    for (Object item : propList) {
                        if (item instanceof BytesRef) {
                            properties.add(BytesRefs.toString(item));
                        } else {
                            throw new ParsingException(propertiesExpr.source(), "Option [properties] must be a list of string literals");
                        }
                    }
                } else {
                    throw new ParsingException(propertiesExpr.source(), "Option [properties] must be a list of string literals");
                }
            }

            // The ingest processor supports an "original" property that includes the raw user-agent string in the output.
            // In ES|QL this is unnecessary since the input expression is already available as a column. Silently ignore it
            // for compatibility with ingest processor configurations.
            optionsMap.remove("original");

            if (optionsMap.isEmpty() == false) {
                throw new ParsingException(
                    source,
                    "Invalid option{} {} in USER_AGENT, expected one of [regex_file, extract_device_type, properties]",
                    optionsMap.size() > 1 ? "s" : "",
                    optionsMap.keySet()
                );
            }
        }

        SequencedMap<String, Class<?>> allFields = UserAgentParsedInfo.getUserAgentInfoFields();
        LinkedHashMap<String, Class<?>> filteredFields = new LinkedHashMap<>();
        boolean finalExtractDeviceType = extractDeviceType;
        for (String property : properties) {
            switch (property) {
                case "name" -> filteredFields.put(UserAgentParsedInfo.NAME, allFields.get(UserAgentParsedInfo.NAME));
                case "version" -> filteredFields.put(UserAgentParsedInfo.VERSION, allFields.get(UserAgentParsedInfo.VERSION));
                case "os" -> {
                    filteredFields.put(UserAgentParsedInfo.OS_NAME, allFields.get(UserAgentParsedInfo.OS_NAME));
                    filteredFields.put(UserAgentParsedInfo.OS_VERSION, allFields.get(UserAgentParsedInfo.OS_VERSION));
                    filteredFields.put(UserAgentParsedInfo.OS_FULL, allFields.get(UserAgentParsedInfo.OS_FULL));
                }
                case "device" -> {
                    filteredFields.put(UserAgentParsedInfo.DEVICE_NAME, allFields.get(UserAgentParsedInfo.DEVICE_NAME));
                    if (finalExtractDeviceType) {
                        filteredFields.put(UserAgentParsedInfo.DEVICE_TYPE, allFields.get(UserAgentParsedInfo.DEVICE_TYPE));
                    }
                }
                default -> throw new ParsingException(
                    source,
                    "Unknown property [{}] in USER_AGENT, expected one of [name, version, os, device]",
                    property
                );
            }
        }

        String finalRegexFile = regexFile;
        return child -> UserAgent.createInitialInstance(
            source,
            child,
            input,
            outputPrefix,
            finalExtractDeviceType,
            finalRegexFile,
            filteredFields
        );
    }

    @Override
    public PlanFactory visitIpLocationCommand(EsqlBaseParser.IpLocationCommandContext ctx) {
        Source source = source(ctx);

        Attribute outputPrefix = visitQualifiedName(ctx.qualifiedName());
        if (outputPrefix == null) {
            throw new ParsingException(source, "IP_LOCATION command requires an output field prefix");
        }

        Expression input = expression(ctx.primaryExpression());
        if (input == null) {
            throw new ParsingException(source, "IP_LOCATION command requires an input expression");
        }

        return applyIpLocationOptions(source, input, outputPrefix, ctx.commandNamedParameters());
    }

    private PlanFactory applyIpLocationOptions(
        Source source,
        Expression input,
        Attribute outputPrefix,
        EsqlBaseParser.CommandNamedParametersContext ctx
    ) {
        MapExpression optionsExpression = ctx == null ? null : visitCommandNamedParameters(ctx);

        String databaseFile = "GeoLite2-City.mmdb";
        boolean firstOnly = true;
        List<String> properties = null;

        if (optionsExpression != null) {
            Map<String, Expression> optionsMap = optionsExpression.keyFoldedMap();

            Expression databaseFileExpr = optionsMap.remove("database_file");
            if (databaseFileExpr != null) {
                if (databaseFileExpr instanceof Literal lit && DataType.isString(lit.dataType())) {
                    databaseFile = BytesRefs.toString(lit.value());
                } else {
                    throw new ParsingException(databaseFileExpr.source(), "Option [database_file] must be a string literal");
                }
            }

            Expression firstOnlyExpr = optionsMap.remove("first_only");
            if (firstOnlyExpr != null) {
                if (firstOnlyExpr instanceof Literal lit && lit.dataType() == DataType.BOOLEAN) {
                    firstOnly = (Boolean) lit.value();
                } else {
                    throw new ParsingException(firstOnlyExpr.source(), "Option [first_only] must be a boolean literal");
                }
            }

            Expression propertiesExpr = optionsMap.remove("properties");
            if (propertiesExpr != null) {
                if (propertiesExpr instanceof Literal propLit && propLit.value() instanceof List<?> propList) {
                    properties = new ArrayList<>();
                    for (Object item : propList) {
                        if (item instanceof BytesRef) {
                            properties.add(BytesRefs.toString(item));
                        } else {
                            throw new ParsingException(propertiesExpr.source(), "Option [properties] must be a list of string literals");
                        }
                    }
                } else {
                    throw new ParsingException(propertiesExpr.source(), "Option [properties] must be a list of string literals");
                }
            }

            if (optionsMap.isEmpty() == false) {
                throw new ParsingException(
                    source,
                    "Invalid option{} {} in IP_LOCATION, expected one of [database_file, first_only, properties]",
                    optionsMap.size() > 1 ? "s" : "",
                    optionsMap.keySet()
                );
            }
        }

        final String finalDatabaseFile = databaseFile;
        final boolean finalFirstOnly = firstOnly;
        final List<String> finalProperties = properties;
        return child -> new UnresolvedIpLocation(source, child, input, outputPrefix, finalDatabaseFile, finalFirstOnly, finalProperties);
    }

    @Override
    public PlanFactory visitStatsCommand(EsqlBaseParser.StatsCommandContext ctx) {
        final ParserUtils.Stats stats = stats(source(ctx), ctx.grouping, ctx.stats);
        // Only the first STATS command in a TS query is treated as the time-series aggregation.
        // After METRICS_INFO, TS_INFO or DESCRIBE, the output is metadata, not time series data, so use regular Aggregate.
        return input -> {
            boolean hasAggregate = IndependentSubqueryJoin.anyMatchInMainScope(input, p -> p instanceof Aggregate);
            boolean hasPromqlCommand = IndependentSubqueryJoin.anyMatchInMainScope(input, p -> p instanceof PromqlCommand);
            boolean hasTimeSeries = hasOuterTimeSeries(input);
            boolean hasInfoCommand = IndependentSubqueryJoin.anyMatchInMainScope(
                input,
                p -> p instanceof MetricsInfo || p instanceof TsInfo || p instanceof Describe
            );
            if (hasAggregate == false && hasPromqlCommand == false && hasTimeSeries && hasInfoCommand == false) {
                return new TimeSeriesAggregate(
                    source(ctx),
                    input,
                    stats.groupings(),
                    stats.aggregates(),
                    null,
                    new UnresolvedTimestamp(source(ctx)),
                    TimeSeriesAggregate.Origin.TS_COMMAND,
                    false
                );
            } else {
                return new Aggregate(source(ctx), input, stats.groupings(), stats.aggregates());
            }
        };
    }

    /**
     * Returns {@code true} if {@code plan} (or any of its non-{@link Subquery}/{@link UnionAll} descendants) holds an
     * {@link UnresolvedRelation} with a time-series {@link IndexMode}. The right side of an {@link IndependentSubqueryJoin}
     * is not searched either.
     * <p>
     * Traversal stops at {@link Subquery} and {@link UnionAll} boundaries so that a {@code TS} command nested inside a
     * {@code FROM} subquery (e.g. {@code FROM (TS k8s), (FROM employees)}) does not cause the outer
     * {@code STATS} to pick {@link TimeSeriesAggregate}.  The outer command is {@code FROM}, not
     * {@code TS}, so time-series aggregate planning must not be triggered by a relation that is
     * isolated inside an independent subquery.
     */
    private static boolean hasOuterTimeSeries(LogicalPlan plan) {
        if (plan instanceof UnionAll || plan instanceof Subquery) {
            return false;
        }
        if (plan instanceof UnresolvedRelation ur && ur.indexMode().isTsdb()) {
            return true;
        }
        for (LogicalPlan child : IndependentSubqueryJoin.mainScopeChildren(plan)) {
            if (hasOuterTimeSeries(child)) {
                return true;
            }
        }
        return false;
    }

    private ParserUtils.Stats stats(
        Source source,
        EsqlBaseParser.FieldsContext groupingsCtx,
        EsqlBaseParser.AggFieldsContext aggregatesCtx
    ) {
        List<NamedExpression> groupings = visitGrouping(groupingsCtx, aggregatesCtx == null ? 0 : aggregatesCtx.aggField().size());
        List<NamedExpression> aggregates = new ArrayList<>(visitAggFields(aggregatesCtx));
        return ParserUtils.buildStats(source, new ArrayList<>(groupings), aggregates);
    }

    @Override
    public PlanFactory visitInlineStatsCommand(EsqlBaseParser.InlineStatsCommandContext ctx) {
        var source = source(ctx);
        if (false == EsqlCapabilities.Cap.INLINE_STATS.isEnabled()) {
            throw new ParsingException(source, "INLINE STATS command currently requires a snapshot build");
        }
        // TODO: drop after next minor release
        if (ctx.INLINESTATS() != null) {
            HeaderWarning.addWarning(
                "Line {}:{}: INLINESTATS is deprecated, use INLINE STATS instead",
                source.source().getLineNumber(),
                source.source().getColumnNumber()
            );
        }
        List<Alias> aggFields = visitAggFields(ctx.stats);
        List<NamedExpression> aggregates = new ArrayList<>(aggFields);
        List<NamedExpression> groupings = visitGrouping(ctx.grouping, aggFields.size());
        aggregates.addAll(groupings);
        return input -> new InlineStats(source, new Aggregate(source, input, new ArrayList<>(groupings), aggregates));
    }

    @Override
    public PlanFactory visitWhereCommand(EsqlBaseParser.WhereCommandContext ctx) {
        Expression expression = expression(ctx.booleanExpression());
        return input -> new Filter(source(ctx), input, expression);
    }

    @Override
    public PlanFactory visitLimitCommand(EsqlBaseParser.LimitCommandContext ctx) {
        Source source = source(ctx);
        Object val = expression(ctx.constant()).fold(FoldContext.small() /* TODO remove me */);

        if (val instanceof Integer i && i >= 0) {
            List<Expression> groupings;

            var limitByGroupKey = ctx.limitByGroupKey();
            if (limitByGroupKey != null) {
                var booleanExpressions = limitByGroupKey.booleanExpression();
                groupings = new ArrayList<>(booleanExpressions.size());
                for (var boolExpr : booleanExpressions) {
                    groupings.add(expression(boolExpr));
                }
                return input -> new LimitBy(source, new Literal(source, i, DataType.INTEGER), input, groupings);
            }

            return input -> new Limit(source, new Literal(source, i, DataType.INTEGER), input);
        }

        String valueType = expression(ctx.constant()).dataType().typeName();

        throw new ParsingException(
            source,
            "value of ["
                + source.text()
                + "] must be a non negative integer, found value ["
                + ctx.constant().getText()
                + "] type ["
                + valueType
                + "]"
        );
    }

    @Override
    public PlanFactory visitSortCommand(EsqlBaseParser.SortCommandContext ctx) {
        List<Order> orders = visitList(this, ctx.orderExpression(), Order.class);
        Source source = source(ctx);
        return input -> new OrderBy(source, input, orders);
    }

    @Override
    public Explain visitExplainCommand(EsqlBaseParser.ExplainCommandContext ctx) {
        return new Explain(source(ctx), plan(ctx.subqueryExpression().query()));
    }

    @Override
    public PlanFactory visitDropCommand(EsqlBaseParser.DropCommandContext ctx) {
        List<NamedExpression> removals = visitQualifiedNamePatterns(ctx.qualifiedNamePatterns(), ne -> {
            if (ne instanceof UnresolvedStar) {
                var src = ne.source();
                throw new ParsingException(src, "Removing all fields is not allowed [{}]", src.text());
            }
        });

        return child -> new Drop(source(ctx), child, removals);
    }

    @Override
    public PlanFactory visitRenameCommand(EsqlBaseParser.RenameCommandContext ctx) {
        List<Alias> renamings = ctx.renameClause().stream().map(this::visitRenameClause).toList();
        return child -> new Rename(source(ctx), child, renamings);
    }

    @Override
    public PlanFactory visitKeepCommand(EsqlBaseParser.KeepCommandContext ctx) {
        final Holder<Boolean> hasSeenStar = new Holder<>(false);
        List<NamedExpression> projections = visitQualifiedNamePatterns(ctx.qualifiedNamePatterns(), ne -> {
            if (ne instanceof UnresolvedStar) {
                if (hasSeenStar.get()) {
                    var src = ne.source();
                    throw new ParsingException(src, "Cannot specify [*] more than once", src.text());
                } else {
                    hasSeenStar.set(Boolean.TRUE);
                }
            }
        });

        return child -> new Keep(source(ctx), child, projections);
    }

    @Override
    public LogicalPlan visitShowInfo(EsqlBaseParser.ShowInfoContext ctx) {
        return new ShowInfo(source(ctx));
    }

    @Override
    public PlanFactory visitEnrichCommand(EsqlBaseParser.EnrichCommandContext ctx) {
        return child -> {
            var source = source(ctx);
            Tuple<Mode, String> tuple = parsePolicyName(ctx.policyName);
            Mode mode = tuple.v1();
            String policyNameString = tuple.v2();

            NamedExpression matchField = ctx.ON() != null ? visitQualifiedNamePattern(ctx.matchField) : new EmptyAttribute(source);
            String patternString = matchField instanceof UnresolvedNamePattern up ? up.pattern()
                : matchField instanceof UnresolvedStar ? WILDCARD
                : null;
            if (patternString != null) {
                throw new ParsingException(
                    source,
                    "Using wildcards [*] in ENRICH WITH projections is not allowed, found [{}]",
                    patternString
                );
            }

            List<NamedExpression> keepClauses = visitList(this, ctx.enrichWithClause(), NamedExpression.class);

            // If this is a remote-only ENRICH, any upstream LOOKUP JOINs need to be treated as remote-only, too.
            // A JOIN subquery runs on its own, so its LOOKUP JOINs are left alone.
            if (mode == Mode.REMOTE) {
                child = child.transformUpSkipBranch(
                    IndependentSubqueryJoin::isSubqueryBranch,
                    p -> p instanceof LookupJoin lj
                        ? new LookupJoin(
                            lj.source(),
                            lj.left(),
                            lj.right(),
                            lj.config(),
                            lj.executesOn() == ExecuteLocation.COORDINATOR ? ExecuteLocation.COORDINATOR : ExecuteLocation.REMOTE
                        )
                        : p
                );
            }

            return new Enrich(
                source,
                child,
                mode,
                Literal.keyword(source(ctx.policyName), policyNameString),
                matchField,
                null,
                Map.of(),
                keepClauses.isEmpty() ? List.of() : keepClauses
            );
        };
    }

    @Override
    public PlanFactory visitChangePointCommand(EsqlBaseParser.ChangePointCommandContext ctx) {
        Source src = source(ctx);
        Attribute value = visitQualifiedName(ctx.value);
        Attribute key = ctx.key == null ? new UnresolvedAttribute(src, "@timestamp") : visitQualifiedName(ctx.key);

        UnresolvedAttribute parsedTargetTypeColumn = visitQualifiedName(ctx.targetType);
        UnresolvedAttribute parsedTargetPvalueColumn = visitQualifiedName(ctx.targetPvalue);

        if (parsedTargetTypeColumn != null && parsedTargetTypeColumn.qualifier() != null) {
            throw qualifiersUnsupportedInFieldDefinitions(parsedTargetTypeColumn.source(), ctx.targetType.getText());
        }

        if (parsedTargetPvalueColumn != null && parsedTargetPvalueColumn.qualifier() != null) {
            throw qualifiersUnsupportedInFieldDefinitions(parsedTargetPvalueColumn.source(), ctx.targetPvalue.getText());
        }
        if (parsedTargetTypeColumn != null) {
            warnIfReservedColumnName(parsedTargetTypeColumn.source(), parsedTargetTypeColumn.name());
        }
        if (parsedTargetPvalueColumn != null) {
            warnIfReservedColumnName(parsedTargetPvalueColumn.source(), parsedTargetPvalueColumn.name());
        }

        Attribute targetType = new ReferenceAttribute(
            src,
            null,
            parsedTargetTypeColumn == null ? "type" : parsedTargetTypeColumn.name(),
            DataType.KEYWORD
        );
        Attribute targetPvalue = new ReferenceAttribute(
            src,
            null,
            parsedTargetPvalueColumn == null ? "pvalue" : parsedTargetPvalueColumn.name(),
            DataType.DOUBLE
        );
        List<Expression> groupings = visitList(this, ctx.groupings, Expression.class);
        return child -> new ChangePoint(src, child, value, key, targetType, targetPvalue, groupings);
    }

    private Tuple<Mode, String> parsePolicyName(EsqlBaseParser.EnrichPolicyNameContext ctx) {
        String stringValue;
        if (ctx.ENRICH_POLICY_NAME() != null) {
            stringValue = ctx.ENRICH_POLICY_NAME().getText();
        } else {
            stringValue = ctx.QUOTED_STRING().getText();
            stringValue = stringValue.substring(1, stringValue.length() - 1);
        }

        int index = stringValue.indexOf(":");
        Mode mode = null;
        if (index >= 0) {
            String modeValue = stringValue.substring(0, index);

            if (modeValue.startsWith("_")) {
                mode = Mode.from(modeValue.substring(1));
            }

            if (mode == null) {
                throw new ParsingException(
                    source(ctx),
                    "Unrecognized value [{}], ENRICH policy qualifier needs to be one of {}",
                    modeValue,
                    Arrays.stream(Mode.values()).map(s -> "_" + s).toList()
                );
            }
        } else {
            mode = Mode.ANY;
        }

        String policyName = index < 0 ? stringValue : stringValue.substring(index + 1);
        return new Tuple<>(mode, policyName);
    }

    @Override
    public LogicalPlan visitTimeSeriesCommand(EsqlBaseParser.TimeSeriesCommandContext ctx) {
        return visitRelation(source(ctx), SourceCommand.TS, ctx.indexPatternAndMetadataFields());
    }

    @Override
    public LogicalPlan visitExternalCommand(EsqlBaseParser.ExternalCommandContext ctx) {
        Source source = source(ctx);
        Expression tablePath = expression(ctx.stringOrParameter());

        MapExpression options = visitCommandNamedParameters(ctx.commandNamedParameters());
        Map<String, Object> config = options != null ? foldOptionLiterals("EXTERNAL", options.keyFoldedMap()) : Map.of();

        // TEMPORARY SHIM: delete when the inline EXTERNAL command is retired in favour of
        // FROM <dataset>. External metadata is otherwise request-driven: a column appears only
        // when the user names it in a METADATA clause (the FROM path). That path surfaces the
        // column in default output and in KEEP *. The legacy EXTERNAL command has no METADATA
        // clause, so to preserve its historical behaviour (_file.* resolvable in WHERE / STATS BY
        // / KEEP) we inject the _file.* names as if the user had written
        // `METADATA _file.path, _file.name, ...`.
        // Analyzer.ResolveExternalRelations binds them to ExternalMetadataAttributes; the
        // EXTERNAL surfacing rule still hides them from default output unless a Keep lists them.
        // There is no schema auto-attach of _file.* on every external source: that leaked
        // columns through DROP / wildcard.
        List<NamedExpression> metadataFields = new ArrayList<>(FileMetadataColumns.NAMES.size());
        for (String name : FileMetadataColumns.NAMES) {
            // _file.record_ref is a FROM-only, request-driven column (it drives _id and forces the
            // reader's row-position channel). The legacy EXTERNAL auto-attach is limited to the
            // historical per-file constant _file.* columns, so it is deliberately excluded here.
            if (FileMetadataColumns.RECORD_REF.equals(name)) {
                continue;
            }
            metadataFields.add(new UnresolvedAttribute(source, name));
        }
        // The config is whatever the user typed. Framework keys are stripped here because the unknown-key check
        // deliberately ignores them, so nothing else would reject one a user supplied -- and a supplied
        // _definition_version would otherwise address a registered dataset's cache entries.
        return new UnresolvedExternalRelation(source, tablePath, ConfigKeyValidator.withoutFrameworkKeys(config), metadataFields);
    }

    @Override
    public LogicalPlan visitEqlCommand(EsqlBaseParser.EqlCommandContext ctx) {
        Source source = source(ctx);
        // Indices are a first-class leading argument (like FROM), not a WITH option; resolution rides the
        // shared field-caps path in ResolveEqlRelation.
        IndexPattern indexPattern = new IndexPattern(source, visitIndexPattern(ctx.indexPattern()));
        String query = eqlQuery(ctx.stringOrParameter());
        // No eql/ql types in this class: they would load with it, failing every ES|QL query in a runtime without those plugins.
        EqlRequests.QueryShape shape = EqlRequests.inspectQuery(source(ctx.stringOrParameter()), query);
        MapExpression options = visitCommandNamedParameters(ctx.commandNamedParameters());
        Map<String, Object> config = new LinkedHashMap<>(options != null ? foldOptionLiterals("EQL", options.keyFoldedMap()) : Map.of());
        if (config.containsKey("indices")) {
            throw new ParsingException(source, "[indices] is a leading argument of the EQL command, not a WITH option");
        }
        EqlRequests.validateOptions(source, config);
        // Metadata columns (e.g. _index, _id, _source) are declared exactly as in FROM; the analyzer validates which
        // ones the EQL delegate can populate and appends them to the output.
        List<NamedExpression> metadataFields = visitMetadataFields(ctx.metadata());
        return new UnresolvedEqlRelation(source, indexPattern, query, config, shape.mode(), shape.hasExplicitLimit(), metadataFields);
    }

    private String eqlQuery(EsqlBaseParser.StringOrParameterContext ctx) {
        Expression query = expression(ctx);
        if (query == MISSING_PARAMETER) {
            // The "Unknown query parameter" error is already recorded; surface it instead of a misleading type error.
            throw ParsingException.combineParsingExceptions(context.params().parsingErrors());
        }
        if (query instanceof Literal literal && literal.value() instanceof BytesRef bytesRef && DataType.isString(literal.dataType())) {
            return BytesRefs.toString(bytesRef);
        }
        String found = switch (query) {
            case Literal literal when literal.value() == null -> "null";
            case Literal literal when literal.value() instanceof List<?> -> "multi-valued " + literal.dataType().typeName();
            case Literal literal -> literal.dataType().typeName();
            case UnresolvedNamePattern pattern -> "pattern";
            case UnresolvedAttribute identifier -> "identifier";
            default -> throw new IllegalStateException("unexpected EQL query expression [" + query + "]");
        };
        throw new ParsingException(
            source(ctx),
            "Query parameter [{}] must be a string to be used as an EQL query, found [{}]",
            ctx.getText(),
            found
        );
    }

    /**
     * Parses a {@code METADATA} clause into its declared fields, rejecting a duplicate declaration at the offending
     * field's source. Shared by {@code FROM} and the {@code EQL} source command, which declare metadata identically.
     * Every name is left unresolved: what it means depends on the source it is read from, which the analyzer decides.
     */
    private List<NamedExpression> visitMetadataFields(EsqlBaseParser.MetadataContext metadataCtx) {
        Map<String, NamedExpression> metadataMap = new LinkedHashMap<>();
        if (metadataCtx != null) {
            for (var c : metadataCtx.UNQUOTED_SOURCE()) {
                String id = c.getText();
                Source src = source(c);
                NamedExpression a = metadataMap.put(id, new UnresolvedMetadataAttributeExpression(src, id));
                if (a != null) {
                    throw new ParsingException(src, "metadata field [" + id + "] already declared [" + a.source().source() + "]");
                }
            }
        }
        return List.of(metadataMap.values().toArray(NamedExpression[]::new));
    }

    /**
     * Folds {@link MapExpression} entries to plain values for the {@code EXTERNAL} options carrier.
     * Every option value must be a {@link Literal} after parameter substitution; non-literal entries
     * (or {@code Literal(null)}) throw {@link ParsingException} at the offending entry's source.
     * {@link BytesRef} normalizes to {@link String} so the carrier matches the dataset path's shape.
     */
    private static Map<String, Object> foldOptionLiterals(String commandName, Map<String, Expression> entries) {
        if (entries.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> folded = new LinkedHashMap<>(entries.size());
        for (Map.Entry<String, Expression> entry : entries.entrySet()) {
            Expression value = entry.getValue();
            if (value instanceof Literal literal) {
                Object literalValue = literal.value();
                if (literalValue == null) {
                    throw new ParsingException(
                        value.source(),
                        "{} option [{}] has null value; null is not a valid option value",
                        commandName,
                        entry.getKey()
                    );
                }
                if (literalValue instanceof BytesRef bytesRef) {
                    folded.put(entry.getKey(), BytesRefs.toString(bytesRef));
                } else if (literal.dataType() == DataType.UNSIGNED_LONG && literalValue instanceof Long biased) {
                    // An unsigned_long literal is stored biased (value - 2^63), so it would otherwise reach option
                    // validation as a small wrapped Long (2^63 -> 0). Restore the true magnitude so range validation
                    // sees the real, out-of-int-range value.
                    folded.put(entry.getKey(), NumericUtils.unsignedLongAsBigInteger(biased));
                } else {
                    folded.put(entry.getKey(), literalValue);
                }
            } else {
                throw new ParsingException(
                    value.source(),
                    "{} options must be literal values; option [{}] has expression [{}]",
                    commandName,
                    entry.getKey(),
                    value.sourceText()
                );
            }
        }
        return folded;
    }

    @Override
    public PlanFactory visitLookupCommand(EsqlBaseParser.LookupCommandContext ctx) {
        if (false == Build.current().isSnapshot()) {
            throw new ParsingException(source(ctx), "LOOKUP__ is in preview and only available in SNAPSHOT build");
        }
        var source = source(ctx);

        @SuppressWarnings("unchecked")
        List<Attribute> matchFields = (List<Attribute>) (List) visitQualifiedNamePatterns(ctx.qualifiedNamePatterns(), ne -> {
            if (ne instanceof UnresolvedNamePattern || ne instanceof UnresolvedStar) {
                var src = ne.source();
                throw new ParsingException(src, "Using wildcards [*] in LOOKUP ON is not allowed yet [{}]", src.text());
            }
            if ((ne instanceof UnresolvedAttribute) == false) {
                throw new IllegalStateException(
                    "visitQualifiedNamePatterns can only return UnresolvedNamePattern, UnresolvedStar or UnresolvedAttribute"
                );
            }
        });

        Literal tableName = Literal.keyword(source, visitIndexPattern(List.of(ctx.indexPattern())));

        return p -> new Lookup(source, p, tableName, matchFields, null /* localRelation will be resolved later*/);
    }

    @Override
    public PlanFactory visitJoinCommand(EsqlBaseParser.JoinCommandContext ctx) {
        var source = source(ctx);
        if (false == EsqlCapabilities.Cap.JOIN_LOOKUP_V12.isEnabled()) {
            throw new ParsingException(source, "JOIN is in preview and only available in SNAPSHOT build");
        }

        if (ctx.subqueryJoinTarget() != null) {
            return switch (ctx.type.getType()) {
                case EsqlBaseParser.DEV_JOIN_LEFT -> subqueryJoin(source, JoinTypes.LEFT, ctx.subqueryJoinTarget(), ctx.joinCondition());
                case EsqlBaseParser.DEV_JOIN_INNER, EsqlBaseParser.DEV_JOIN_BARE -> subqueryJoin(
                    source,
                    JoinTypes.INNER,
                    ctx.subqueryJoinTarget(),
                    ctx.joinCondition()
                );
                default -> throw new AssertionError("the grammar has no [" + ctx.type.getText() + " JOIN] on a subquery");
            };
        }

        if (ctx.type.getType() != EsqlBaseParser.JOIN_LOOKUP) {
            throw new ParsingException(source, "only LOOKUP JOIN available, {} JOIN unsupported at the moment", ctx.type.getText());
        }

        var target = ctx.lookupJoinTarget();
        var rightPattern = visitIndexPattern(List.of(target.index));
        if (rightPattern.contains(WILDCARD)) {
            throw new ParsingException(source(target), "invalid index pattern [{}], * is not allowed in LOOKUP JOIN", rightPattern);
        }
        var rightPatternSplit = RemoteClusterAware.splitIndexName(rightPattern);
        var mode = Objects.equals(rightPatternSplit.clusterAlias(), "_coordinator") ? ExecuteLocation.COORDINATOR : ExecuteLocation.ANY;
        if (rightPatternSplit.clusterAlias() != null && mode != ExecuteLocation.COORDINATOR) {
            throw new ParsingException(
                source(target),
                "invalid index pattern [{}], remote clusters are not supported with LOOKUP JOIN",
                rightPattern
            );
        }
        if (rightPattern.contains(IndexNameExpressionResolver.SelectorResolver.SELECTOR_SEPARATOR)) {
            throw new ParsingException(
                source(target),
                "invalid index pattern [{}], index pattern selectors are not supported in LOOKUP JOIN",
                rightPattern
            );
        }

        UnresolvedRelation right = new UnresolvedRelation(
            source(target),
            new IndexPattern(source(target.index), rightPatternSplit.indexExpression()),
            false,
            emptyList(),
            IndexMode.LOOKUP,
            null
        );

        var condition = ctx.joinCondition();
        var joinInfo = typedParsing(this, condition, JoinInfo.class);

        return p -> new LookupJoin(
            source,
            p,
            right,
            joinInfo.joinFields(),
            Predicates.combineAndWithSource(joinInfo.joinExpressions(), source(condition)),
            mode
        );
    }

    /**
     * Builds {@code LEFT OUTER JOIN (subquery) ON field1, field2} or {@code INNER JOIN (subquery) ON field1, field2}, also written
     * {@code LEFT JOIN} and {@code JOIN}. Each field names a column on both sides. A bare {@code x} in place of the subquery is
     * short for {@code (FROM x)}, see {@link #fromRelation}.
     */
    private PlanFactory subqueryJoin(
        Source source,
        JoinType type,
        EsqlBaseParser.SubqueryJoinTargetContext target,
        EsqlBaseParser.JoinConditionContext condition
    ) {
        var expressions = visitList(this, condition.booleanExpression(), Expression.class);
        rejectAnyParams(expressions, "in a subquery JOIN condition");
        for (Expression expression : expressions) {
            if (expression instanceof UnresolvedAttribute == false) {
                throw new ParsingException(
                    expression.source(),
                    "JOIN on a subquery only supports a comma separated list of fields in ON, found [{}]",
                    expression.sourceText()
                );
            }
        }
        List<Attribute> joinFields = processFieldBasedJoin(expressions).joinFields();
        LogicalPlan subquery = target.subquery() != null ? visitSubquery(target.subquery()) : fromRelation(target.indexPattern());
        return p -> new SubqueryJoin(source, p, subquery, new JoinConfig(type, joinFields, joinFields, null));
    }

    /**
     * The plan of {@code FROM x} for the bare {@code x} of {@code JOIN x}: the relation that {@code FROM x} parses to, except that its
     * source is just {@code x}. So x resolves as it would there: views, datasets and named subquery names are all substituted for
     * {@code FROM} relations, wherever they are in the plan.
     * <p>
     * Unlike {@code FROM}, x names a single index pattern, view, dataset or named subquery: a quoted list such as {@code "a,b"} is
     * rejected, and joining more than one takes a subquery, {@code JOIN (FROM a, b)}.
     */
    private LogicalPlan fromRelation(EsqlBaseParser.IndexPatternContext ctx) {
        Source source = source(ctx);
        String pattern = visitIndexPattern(List.of(ctx));
        if (pattern.contains(",")) {
            throw new ParsingException(
                source,
                "JOIN target must be one index pattern, view, dataset or named subquery, found [{}]; use [(FROM {})] for a list",
                source.text(),
                source.text()
            );
        }
        IndexPattern table = new IndexPattern(source, pattern);
        return new UnresolvedRelation(source, table, false, emptyList(), null, SourceCommand.FROM);
    }

    private record JoinInfo(List<Attribute> joinFields, List<Expression> joinExpressions) {}

    /**
     * A join condition is not a filter that can drop a part, as the join keys are what the join is about: a parameter that stands
     * for "Any" in it is reported with that reason, and not with the error of the condition not being what a join supports.
     */
    private void rejectAnyParams(List<Expression> conditions, String where) {
        for (Expression condition : conditions) {
            List<Expression> anyParams = condition.collect(AnyParam.class::isInstance);
            if (anyParams.isEmpty() == false) {
                AnyParam any = (AnyParam) anyParams.getFirst();
                throw anyParamError(anyParamValue(), any.source(), any.parameterText(), where);
            }
        }
    }

    @Override
    public JoinInfo visitJoinCondition(EsqlBaseParser.JoinConditionContext ctx) {
        var expressions = visitList(this, ctx.booleanExpression(), Expression.class);
        if (expressions.isEmpty()) {
            throw new ParsingException(source(ctx), "JOIN ON clause cannot be empty");
        }
        rejectAnyParams(expressions, "in a LOOKUP JOIN condition");

        // Inspect the first expression to determine the type of join (field-based or expression-based)
        // We treat literals as field-based as it is more likely the user was trying to write a field name
        // and so the field based error message is more helpful
        boolean isFieldBased = expressions.get(0) instanceof UnresolvedAttribute || expressions.get(0) instanceof Literal;

        if (isFieldBased) {
            return processFieldBasedJoin(expressions);
        } else {
            return processExpressionBasedJoin(expressions, ctx);
        }
    }

    private JoinInfo processFieldBasedJoin(List<Expression> expressions) {
        List<Attribute> joinFields = new ArrayList<>(expressions.size());
        for (var f : expressions) {
            // verify each field is an unresolved attribute
            if (f instanceof UnresolvedAttribute ua) {
                if (ua.qualifier() != null) {
                    throw new ParsingException(
                        ua.source(),
                        "JOIN ON clause only supports unqualified fields, found [{}]",
                        ua.qualifiedName()
                    );
                }
                joinFields.add(ua);
            } else {
                throw new ParsingException(
                    f.source(),
                    "JOIN ON clause must be a comma separated list of fields or a single expression, found [{}]",
                    f.sourceText()
                );
            }
        }
        validateJoinFields(joinFields);
        return new JoinInfo(joinFields, emptyList());
    }

    private JoinInfo processExpressionBasedJoin(List<Expression> expressions, EsqlBaseParser.JoinConditionContext ctx) {
        if (LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled() == false) {
            throw new ParsingException(source(ctx), "JOIN ON clause only supports fields at the moment.");
        }
        List<Attribute> joinFields = new ArrayList<>();
        List<Expression> joinExpressions = new ArrayList<>();
        if (expressions.size() != 1) {
            throw new ParsingException(
                source(ctx),
                "JOIN ON clause with expressions only supports a single expression, found [{}]",
                expressions
            );
        }
        expressions = Predicates.splitAnd(expressions.get(0));
        for (var f : expressions) {
            addJoinExpression(f, joinFields, joinExpressions, ctx);
        }
        if (joinFields.isEmpty()) {
            throw new ParsingException(
                source(ctx),
                "JOIN ON clause with expressions must contain at least one condition relating the left index and the lookup index"
            );
        }
        return new JoinInfo(joinFields, joinExpressions);
    }

    private void addJoinExpression(
        Expression exp,
        List<Attribute> joinFields,
        List<Expression> joinExpressions,
        EsqlBaseParser.JoinConditionContext ctx
    ) {
        exp = handleNegationOfEquals(exp);
        if (containsBareFieldsInBooleanExpression(exp)) {
            throw new ParsingException(
                source(ctx),
                "JOIN ON clause only supports fields or AND of Binary Expressions at the moment, found [{}]",
                exp.sourceText()
            );
        }
        if (exp instanceof EsqlBinaryComparison comparison
            && comparison.left() instanceof UnresolvedAttribute left
            && comparison.right() instanceof UnresolvedAttribute right) {
            joinFields.add(left);
            joinFields.add(right);
        }
        joinExpressions.add(exp);
    }

    private boolean containsBareFieldsInBooleanExpression(Expression expression) {
        if (expression instanceof UnresolvedAttribute) {
            return true; // This is a bare field
        }
        if (expression instanceof EsqlBinaryComparison) {
            return false; // This is a binary comparison, not a bare field
        }
        if (expression instanceof BinaryLogic binaryLogic) {
            // Check if either side contains bare fields
            return containsBareFieldsInBooleanExpression(binaryLogic.left()) || containsBareFieldsInBooleanExpression(binaryLogic.right());
        }
        // For other expression types (functions, constants, etc.), they are not bare fields
        return false;
    }

    private void validateJoinFields(List<Attribute> joinFields) {
        if (joinFields.size() > 1) {
            Set<String> matchFieldNames = new LinkedHashSet<>();
            for (Attribute field : joinFields) {
                if (matchFieldNames.add(field.name()) == false) {
                    throw new ParsingException(
                        field.source(),
                        "JOIN ON clause does not support multiple fields with the same name, found multiple instances of [{}]",
                        field.name()
                    );
                }
            }
        }
    }

    private Expression handleNegationOfEquals(Expression f) {
        if (f instanceof Not not && not.children().size() == 1 && not.children().get(0) instanceof Equals equals) {
            // we only support NOT on Equals, by converting it to NotEquals
            return equals.negate();
        }
        return f;
    }

    @Override
    @SuppressWarnings("unchecked")
    public PlanFactory visitForkCommand(EsqlBaseParser.ForkCommandContext ctx) {
        boolean duplicate = forkSeenInScope;
        forkSeenInScope = true;
        List<PlanFactory> subQueries = visitForkSubQueries(ctx.forkSubQueries());
        // Hard ceiling: the setting maxValue. The configured cluster setting or pragma is enforced later in Fork.checkBranchCount.
        int maxBranches = QueryPragmas.MAX_BRANCH_COUNT_PER_MERGE_MAX;
        if (subQueries.size() > maxBranches) {
            throw new ParsingException(source(ctx), "FORK supports up to " + maxBranches + " branches");
        }

        return input -> {
            List<LogicalPlan> subPlans = subQueries.stream().map(planFactory -> planFactory.apply(input)).toList();
            Fork fork = new Fork(source(ctx), subPlans, List.of());
            if (duplicate) {
                throw new VerificationException(List.of(Failure.fail(fork, Fork.MULTIPLE_FORKS_ERROR)));
            }
            planSize.checkPlanWidth(fork, QueryPragmas.MAX_PARSED_BRANCH_COUNT);
            return fork;
        };
    }

    @Override
    public List<PlanFactory> visitForkSubQueries(EsqlBaseParser.ForkSubQueriesContext ctx) {
        ArrayList<PlanFactory> list = new ArrayList<>(ctx.forkSubQuery().size());
        int count = 1; // automatic fork branch ids start at 1

        for (var subQueryCtx : ctx.forkSubQuery()) {
            var subQuery = visitForkSubQuery(subQueryCtx);
            var literal = Literal.keyword(source(ctx), "fork" + count++);
            PlanFactory eval = p -> new Eval(source(ctx), subQuery.apply(p), List.of(new Alias(source(ctx), Fork.FORK_FIELD, literal)));
            list.add(eval);
        }
        return list;
    }

    // TODO: FORK branch commands are not added to commandCount, so they do not count towards ParsingContext#maxCommandCount.
    // See https://github.com/elastic/esql-planning/issues/2322
    @Override
    public PlanFactory visitForkSubQuery(EsqlBaseParser.ForkSubQueryContext ctx) {
        var subCtx = ctx.forkSubQueryCommand();
        if (subCtx instanceof EsqlBaseParser.SingleForkSubQueryCommandContext sglCtx) {
            return typedParsing(this, sglCtx.forkSubQueryProcessingCommand(), PlanFactory.class);
        } else if (subCtx instanceof EsqlBaseParser.CompositeForkSubQueryContext compCtx) {
            return visitCompositeForkSubQuery(compCtx);
        } else {
            throw new AssertionError("Unknown context: " + ctx);
        }
    }

    @Override
    public PlanFactory visitCompositeForkSubQuery(EsqlBaseParser.CompositeForkSubQueryContext ctx) {
        PlanFactory lowerPlan = ParserUtils.typedParsing(this, ctx.forkSubQueryCommand(), PlanFactory.class);
        PlanFactory makePlan = typedParsing(this, ctx.forkSubQueryProcessingCommand(), PlanFactory.class);
        return input -> makePlan.apply(lowerPlan.apply(input));
    }

    @Override
    public PlanFactory visitFuseCommand(EsqlBaseParser.FuseCommandContext ctx) {
        Source source = source(ctx);
        return input -> {
            Attribute scoreAttr = visitFuseScoreBy(ctx.fuseConfiguration(), source);
            Attribute discriminatorAttr = visitFuseGroupBy(ctx.fuseConfiguration(), source);

            List<NamedExpression> keys = visitFuseKeyBy(ctx.fuseConfiguration(), source);

            MapExpression options = visitFuseOptions(ctx.fuseConfiguration());

            String fuseTypeName = ctx.fuseType == null ? Fuse.FuseType.RRF.name() : visitIdentifier(ctx.fuseType);
            Fuse.FuseType fuseType;
            try {
                fuseType = Fuse.FuseType.valueOf(fuseTypeName.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new ParsingException(source(ctx), "Fuse type " + fuseTypeName + " is not supported");
            }

            return new Fuse(source, input, scoreAttr, discriminatorAttr, keys, fuseType, options);
        };
    }

    private Attribute visitFuseScoreBy(List<EsqlBaseParser.FuseConfigurationContext> fuseConfigurationContexts, Source source) {
        Attribute scoreAttr = null;
        for (EsqlBaseParser.FuseConfigurationContext fuseConfigurationContext : fuseConfigurationContexts) {
            if (fuseConfigurationContext.score != null) {
                if (scoreAttr != null) {
                    throw new ParsingException(source(fuseConfigurationContext), "Only one SCORE BY can be specified");
                }
                scoreAttr = visitQualifiedName(fuseConfigurationContext.score);
            }
        }

        return scoreAttr == null ? new UnresolvedAttribute(source, MetadataAttribute.SCORE) : scoreAttr;
    }

    private Attribute visitFuseGroupBy(List<EsqlBaseParser.FuseConfigurationContext> fuseConfigurationContexts, Source source) {
        Attribute groupByAttr = null;
        for (EsqlBaseParser.FuseConfigurationContext fuseConfigurationContext : fuseConfigurationContexts) {
            if (fuseConfigurationContext.group != null) {
                if (groupByAttr != null) {
                    throw new ParsingException(source(fuseConfigurationContext), "Only one GROUP BY can be specified");
                }
                groupByAttr = visitQualifiedName(fuseConfigurationContext.group);
            }
        }

        return groupByAttr == null ? new UnresolvedAttribute(source, Fork.FORK_FIELD) : groupByAttr;
    }

    private List<NamedExpression> visitFuseKeyBy(List<EsqlBaseParser.FuseConfigurationContext> fuseConfigurationContexts, Source source) {
        List<NamedExpression> keys = null;

        for (EsqlBaseParser.FuseConfigurationContext fuseConfigurationContext : fuseConfigurationContexts) {
            if (fuseConfigurationContext.key != null) {
                if (keys != null) {
                    throw new ParsingException(source(fuseConfigurationContext), "Only one KEY BY can be specified");
                }

                keys = visitList(this, fuseConfigurationContext.key.qualifiedName(), NamedExpression.class);
            }
        }

        return keys == null
            ? List.of(new UnresolvedAttribute(source, IdFieldMapper.NAME), new UnresolvedAttribute(source, MetadataAttribute.INDEX))
            : keys;
    }

    private MapExpression visitFuseOptions(List<EsqlBaseParser.FuseConfigurationContext> fuseConfigurationContexts) {
        MapExpression options = null;

        for (EsqlBaseParser.FuseConfigurationContext fuseConfigurationContext : fuseConfigurationContexts) {
            if (fuseConfigurationContext.options != null) {
                if (options != null) {
                    throw new ParsingException(source(fuseConfigurationContext), "Only one WITH can be specified");
                }
                options = visitMapExpression(fuseConfigurationContext.options);
            }
        }

        return options;
    }

    @Override
    public PlanFactory visitRerankCommand(EsqlBaseParser.RerankCommandContext ctx) {
        Source source = source(ctx);

        if (context.inferenceSettings().rerankEnabled() == false) {
            throw new ParsingException(source, "RERANK command is disabled in settings.");
        }

        List<Alias> rerankFields = visitInputFields(ctx.rerankFields);
        Expression queryText = expression(ctx.queryText);
        Attribute scoreAttribute = visitQualifiedName(ctx.targetField, new UnresolvedAttribute(source, MetadataAttribute.SCORE));
        if (scoreAttribute.qualifier() != null) {
            throw qualifiersUnsupportedInFieldDefinitions(scoreAttribute.source(), ctx.targetField.getText());
        }
        Literal rowLimit = Literal.integer(source, context.inferenceSettings().rerankRowLimit());

        return p -> applyRerankOptions(
            new Rerank(source, p, rowLimit, queryText, rerankFields, scoreAttribute),
            ctx.commandNamedParameters()
        );
    }

    private Rerank applyRerankOptions(Rerank rerank, EsqlBaseParser.CommandNamedParametersContext ctx) {
        MapExpression optionExpression = visitCommandNamedParameters(ctx);

        if (optionExpression == null) {
            return rerank;
        }

        Map<String, Expression> optionsMap = optionExpression.keyFoldedMap();
        Expression inferenceId = optionsMap.remove(Rerank.INFERENCE_ID_OPTION_NAME);

        if (inferenceId != null) {
            rerank = applyInferenceId(rerank, inferenceId);
        }

        Expression timeoutExpr = optionsMap.remove(Rerank.TIMEOUT_OPTION_NAME);
        if (timeoutExpr != null) {
            rerank = rerank.withTimeout(parseTimeoutOption(timeoutExpr, Rerank.TIMEOUT_OPTION_NAME, "RERANK"));
        }

        if (optionsMap.isEmpty() == false) {
            throw new ParsingException(
                source(ctx),
                "Invalid option [{}] in RERANK, expected one of [{}]",
                optionsMap.keySet().stream().findAny().get(),
                rerank.validOptionNames()
            );
        }

        return rerank;
    }

    @Override
    public PlanFactory visitHighlightCommand(EsqlBaseParser.HighlightCommandContext ctx) {
        Source source = source(ctx);
        String prefix = highlightPrefix(ctx);
        Expression query = ctx.queryExpression == null ? null : expression(ctx.queryExpression);
        List<NamedExpression> fields = ctx.highlightFields == null ? List.of() : visitQualifiedNamePatterns(ctx.highlightFields, ne -> {
            if (ne instanceof UnresolvedNamePattern up) {
                throw new ParsingException(ne.source(), "Invalid pattern [{}] in HIGHLIGHT ON, expected field names or [*]", up.pattern());
            }
        });
        if (fields.size() > 1 && fields.stream().anyMatch(f -> f instanceof UnresolvedStar)) {
            throw new ParsingException(source, "HIGHLIGHT ON [*] cannot be combined with other fields");
        }
        boolean derivedFields = fields.isEmpty() || fields.getFirst() instanceof UnresolvedStar;
        List<Attribute> generatedFields = derivedFields ? List.of() : Highlight.generatedAttributesFor(source, prefix, fields);
        return p -> applyHighlightOptions(
            new Highlight(source, p, prefix, query, false, derivedFields, fields, null, generatedFields, null, Map.of()),
            ctx.commandNamedParameters()
        );
    }

    private String highlightPrefix(EsqlBaseParser.HighlightCommandContext ctx) {
        if (ctx.prefix == null) {
            return Highlight.DEFAULT_PREFIX;
        }
        String prefixKeyword = visitIdentifier(ctx.prefixKeyword);
        if (HIGHLIGHT_PREFIX_KEYWORD.equalsIgnoreCase(prefixKeyword) == false) {
            throw new ParsingException(
                source(ctx.prefixKeyword),
                "Invalid modifier [{}] in HIGHLIGHT, expected [{}]",
                prefixKeyword,
                HIGHLIGHT_PREFIX_KEYWORD
            );
        }
        String prefix = BytesRefs.toString(visitString(ctx.prefix).fold(FoldContext.small()));
        // The prefix starts every generated column name.
        warnIfReservedColumnName(source(ctx.prefix), prefix);
        return prefix;
    }

    private Highlight applyHighlightOptions(Highlight h, EsqlBaseParser.CommandNamedParametersContext ctx) {
        MapExpression options = ctx == null ? null : visitCommandNamedParameters(ctx);
        if (options == null) {
            return h;
        }

        Map<String, Expression> optionsMap = options.keyFoldedMap();
        Set<String> unknown = new HashSet<>(optionsMap.keySet());
        unknown.removeAll(Highlight.validOptionNames());
        if (unknown.isEmpty() == false) {
            throw new ParsingException(
                source(ctx),
                "Invalid option [{}] in HIGHLIGHT, expected one of [{}]",
                unknown.iterator().next(),
                Highlight.validOptionNames()
            );
        }
        // Every HIGHLIGHT option takes a constant; the grammar also admits a nested map. Rejecting here keeps the source
        // position: a non-literal value is not foldable, so analysis skips it and it would otherwise fail while folding
        // on every data node, with no position to report.
        for (Map.Entry<String, Expression> option : optionsMap.entrySet()) {
            Expression value = option.getValue();
            if (value instanceof Literal == false) {
                throw new ParsingException(
                    value.source(),
                    "Invalid value for option [{}] in HIGHLIGHT, expected a constant, found [{}]",
                    option.getKey(),
                    value.sourceText()
                );
            }
        }
        return h.withOptions(options);
    }

    @Override
    public PlanFactory visitDenseVectorCommand(EsqlBaseParser.DenseVectorCommandContext ctx) {
        Source source = source(ctx);

        if (context.inferenceSettings().denseVectorEnabled() == false) {
            throw new ParsingException(source, "DENSE_VECTOR command is disabled in settings.");
        }

        // Explicit field list; no expressions or renames.
        List<NamedExpression> fields = ctx.qualifiedNames() == null
            ? List.<NamedExpression>of()
            : ctx.qualifiedNames().qualifiedName().stream().map(qn -> (NamedExpression) visitQualifiedName(qn)).toList();
        DenseVector.OutputNaming naming = denseVectorNaming(ctx.denseVectorNaming(), fields);
        if (fields.isEmpty()) {
            // A naming clause with nothing after it is a different mistake from omitting the field list altogether, and the
            // caret sits on the command either way, so the message has to carry the distinction.
            throw ctx.denseVectorNaming() == null
                ? new ParsingException(source, "DENSE_VECTOR requires at least one input field")
                : new ParsingException(source, "DENSE_VECTOR requires at least one input field after the naming clause");
        }
        Literal rowLimit = Literal.integer(source, context.inferenceSettings().denseVectorRowLimit());
        return p -> applyDenseVectorOptions(new DenseVector(source, p, rowLimit, fields, naming), ctx.commandNamedParameters());
    }

    /**
     * Resolves the optional naming clause to the naming of the generated columns. Absent, every field takes the default
     * {@code <field>_dense_vector}. The two forms are distinguished by the grammar: an identifier after {@code =} names a single
     * output column outright, a string closed by {@code ON} supplies a suffix shared by every listed field.
     */
    private DenseVector.OutputNaming denseVectorNaming(EsqlBaseParser.DenseVectorNamingContext ctx, List<NamedExpression> fields) {
        return switch (ctx) {
            case null -> DenseVector.OutputNaming.DEFAULT;
            case EsqlBaseParser.DenseVectorLiteralInputContext literalCtx -> throw literalInputRejected(literalCtx);
            case EsqlBaseParser.DenseVectorSuffixContext suffixCtx -> DenseVector.OutputNaming.suffixed(denseVectorSuffix(suffixCtx));
            case EsqlBaseParser.DenseVectorTargetNameContext targetCtx -> DenseVector.OutputNaming.explicit(
                denseVectorTargetName(targetCtx, fields)
            );
            default -> throw new IllegalStateException("Unhandled DENSE_VECTOR naming clause [" + ctx.getClass().getSimpleName() + "]");
        };
    }

    /**
     * A string after {@code =} is the head of a suffix clause right up to the point {@code ON} fails to arrive, so the grammar
     * accepts this shape only so the two cases can be told apart here: the suffix keyword means the clause is unterminated,
     * anything else means the input is a literal, which DENSE_VECTOR does not take.
     */
    private ParsingException literalInputRejected(EsqlBaseParser.DenseVectorLiteralInputContext ctx) {
        if (ctx.targetField != null && DENSE_VECTOR_SUFFIX_KEYWORD.equalsIgnoreCase(ctx.targetField.getText())) {
            return new ParsingException(
                source(ctx.literalInput),
                "Missing [ON] after [{} = {}] in DENSE_VECTOR; the suffix clause must be followed by [ON <field>, ...]",
                DENSE_VECTOR_SUFFIX_KEYWORD,
                ctx.literalInput.getText()
            );
        }
        return new ParsingException(
            source(ctx.literalInput),
            "DENSE_VECTOR input must be a field name, found string literal [{}]; compute the value with EVAL first "
                + "and embed the resulting column",
            ctx.literalInput.getText()
        );
    }

    private String denseVectorSuffix(EsqlBaseParser.DenseVectorSuffixContext ctx) {
        String suffixKeyword = visitIdentifier(ctx.suffixKeyword);
        if (DENSE_VECTOR_SUFFIX_KEYWORD.equalsIgnoreCase(suffixKeyword) == false) {
            throw new ParsingException(
                source(ctx.suffixKeyword),
                "Invalid modifier [{}] in DENSE_VECTOR, expected [{}]",
                suffixKeyword,
                DENSE_VECTOR_SUFFIX_KEYWORD
            );
        }
        String suffix = BytesRefs.toString(visitString(ctx.suffix).fold(FoldContext.small()));
        // A whitespace-only suffix would silently produce a column whose name differs from its input only by trailing spaces.
        if (suffix.isBlank()) {
            throw new ParsingException(source(ctx.suffix), "Option [{}] in DENSE_VECTOR must not be blank", DENSE_VECTOR_SUFFIX_KEYWORD);
        }
        return suffix;
    }

    private String denseVectorTargetName(EsqlBaseParser.DenseVectorTargetNameContext ctx, List<NamedExpression> fields) {
        Attribute targetField = visitQualifiedName(ctx.targetField);
        if (targetField.qualifier() != null) {
            throw qualifiersUnsupportedInFieldDefinitions(targetField.source(), ctx.targetField.getText());
        }
        // One name cannot serve several generated columns; the suffix form is what scales to a list.
        if (fields.size() > 1) {
            throw new ParsingException(
                targetField.source(),
                "Naming a single output column with [=] in DENSE_VECTOR requires exactly one input field, found [{}]; "
                    + "use [{} = \"<suffix>\" ON ...] to name several",
                fields.size(),
                DENSE_VECTOR_SUFFIX_KEYWORD
            );
        }
        return targetField.name();
    }

    private DenseVector applyDenseVectorOptions(DenseVector denseVector, EsqlBaseParser.CommandNamedParametersContext ctx) {
        MapExpression optionsExpression = (ctx == null) ? null : visitCommandNamedParameters(ctx);

        Map<String, Expression> optionsMap = optionsExpression == null ? new HashMap<>() : optionsExpression.keyFoldedMap();

        // inference_id resolution precedence: WITH { "inference_id" } > cluster default setting > built-in default.
        // The built-in default is already baked into the DenseVector node (DenseVector.DEFAULT_INFERENCE_ID), so we only
        // override it here when the query supplies a WITH id or a cluster-level default is configured.
        Expression inferenceId = optionsMap.remove(DenseVector.INFERENCE_ID_OPTION_NAME);
        if (inferenceId != null) {
            denseVector = applyInferenceId(denseVector, inferenceId);
        } else {
            String clusterDefault = context.inferenceSettings().denseVectorDefaultInferenceId();
            if (clusterDefault.isEmpty() == false) {
                denseVector = denseVector.withInferenceId(Literal.keyword(denseVector.source(), clusterDefault));
            }
        }

        Expression timeoutExpr = optionsMap.remove(DenseVector.TIMEOUT_OPTION_NAME);
        if (timeoutExpr != null) {
            denseVector = denseVector.withTimeout(parseTimeoutOption(timeoutExpr, DenseVector.TIMEOUT_OPTION_NAME, "DENSE_VECTOR"));
        }

        Expression typeExpr = optionsMap.remove(DenseVector.TYPE_OPTION_NAME);
        if (typeExpr != null) {
            denseVector = denseVector.withInputType(parseDenseVectorType(typeExpr));
        }

        if (optionsMap.isEmpty() == false) {
            throw new ParsingException(
                source(ctx),
                "Invalid option [{}] in DENSE_VECTOR, expected one of [{}]",
                optionsMap.keySet().stream().findAny().get(),
                denseVector.validOptionNames()
            );
        }

        // Both fallback endpoints embed text, and no multimodal endpoint is a default anywhere in the product, so an image input
        // has nothing to fall back to. The query text alone settles this, so it is reported before any endpoint is looked up.
        if (denseVector.inferenceIdIsFallback() && denseVector.inputType() == org.elasticsearch.inference.DataType.IMAGE) {
            throw new ParsingException(
                denseVector.source(),
                "Option [{}] with value [image] in DENSE_VECTOR requires option [{}]",
                DenseVector.TYPE_OPTION_NAME,
                DenseVector.INFERENCE_ID_OPTION_NAME
            );
        }

        return denseVector;
    }

    public PlanFactory visitCompletionCommand(EsqlBaseParser.CompletionCommandContext ctx) {
        Source source = source(ctx);

        if (context.inferenceSettings().completionEnabled() == false) {
            throw new ParsingException(source, "COMPLETION command is disabled in settings.");
        }

        Expression prompt = expression(ctx.prompt);
        Attribute targetField = visitQualifiedName(ctx.targetField, new UnresolvedAttribute(source, Completion.DEFAULT_OUTPUT_FIELD_NAME));

        if (targetField.qualifier() != null) {
            throw qualifiersUnsupportedInFieldDefinitions(targetField.source(), ctx.targetField.getText());
        }

        Literal rowLimit = Literal.integer(source, context.inferenceSettings().completionRowLimit());

        return p -> applyCompletionOptions(new Completion(source, p, rowLimit, prompt, targetField), ctx.commandNamedParameters());
    }

    private Completion applyCompletionOptions(Completion completion, EsqlBaseParser.CommandNamedParametersContext ctx) {
        MapExpression optionsExpression = ctx == null ? null : visitCommandNamedParameters(ctx);

        if (optionsExpression == null || optionsExpression.containsKey(Completion.INFERENCE_ID_OPTION_NAME) == false) {
            // Having a mandatory named parameter for inference_id is an antipattern, but it will be optional in the future when we have a
            // default LLM. It is better to keep inference_id as a named parameter and relax the syntax when it will become optional than
            // completely change the syntax in the future.
            throw new ParsingException(
                completion.source(),
                "Missing mandatory option [{}] in COMPLETION",
                Completion.INFERENCE_ID_OPTION_NAME
            );
        }

        Map<String, Expression> optionsMap = optionsExpression.keyFoldedMap();

        Expression inferenceId = optionsMap.remove(Completion.INFERENCE_ID_OPTION_NAME);
        if (inferenceId != null) {
            completion = applyInferenceId(completion, inferenceId);
        }

        Expression taskSettings = optionsMap.remove(Completion.TASK_SETTINGS_OPTION_NAME);
        if (taskSettings != null) {
            if (taskSettings instanceof MapExpression == false) {
                throw new ParsingException(
                    taskSettings.source(),
                    "Option [{}] must be a map, found [{}]",
                    Completion.TASK_SETTINGS_OPTION_NAME,
                    taskSettings.source().text()
                );
            }
            completion = completion.withTaskSettings((MapExpression) taskSettings);
        }

        Expression timeoutExpr = optionsMap.remove(Completion.TIMEOUT_OPTION_NAME);
        if (timeoutExpr != null) {
            completion = completion.withTimeout(parseTimeoutOption(timeoutExpr, Completion.TIMEOUT_OPTION_NAME, "COMPLETION"));
        }

        if (optionsMap.isEmpty() == false) {
            throw new ParsingException(
                source(ctx),
                "Invalid option [{}] in COMPLETION, expected one of [{}]",
                optionsMap.keySet().stream().findAny().get(),
                completion.validOptionNames()
            );
        }

        return completion;
    }

    private TimeValue parseTimeoutOption(Expression timeoutExpr, String optionName, String commandName) {
        if (timeoutExpr instanceof Literal == false || DataType.isString(timeoutExpr.dataType()) == false) {
            throw new ParsingException(
                timeoutExpr.source(),
                "Option [{}] in {} must be a string literal (e.g. \"30s\"), found [{}]",
                optionName,
                commandName,
                timeoutExpr.source().text()
            );
        }
        String timeoutStr = BytesRefs.toString(((Literal) timeoutExpr).value());
        try {
            return TimeValue.parseTimeValue(timeoutStr, optionName);
        } catch (IllegalArgumentException e) {
            throw new ParsingException(
                timeoutExpr.source(),
                "Invalid timeout value [{}] for option [{}] in {}: [{}]",
                timeoutStr,
                optionName,
                commandName,
                e.getMessage()
            );
        }
    }

    /**
     * Resolves the DENSE_VECTOR {@code type} option to an input modality. Accepts {@code text} and {@code image}, returning the
     * matching {@link org.elasticsearch.inference.DataType}. Any other value raises a {@link ParsingException}.
     */
    private org.elasticsearch.inference.DataType parseDenseVectorType(Expression typeExpr) {
        if (typeExpr instanceof Literal == false || DataType.isString(typeExpr.dataType()) == false) {
            throw new ParsingException(
                typeExpr.source(),
                "Option [{}] in DENSE_VECTOR must be a string literal (one of [text, image]), found [{}]",
                DenseVector.TYPE_OPTION_NAME,
                typeExpr.source().text()
            );
        }
        String typeStr = BytesRefs.toString(((Literal) typeExpr).value());
        return switch (typeStr.trim().toLowerCase(java.util.Locale.ROOT)) {
            case "text" -> org.elasticsearch.inference.DataType.TEXT;
            case "image" -> org.elasticsearch.inference.DataType.IMAGE;
            default -> throw new ParsingException(
                typeExpr.source(),
                "Invalid value [{}] for option [{}] in DENSE_VECTOR, expected one of [text, image]",
                typeStr,
                DenseVector.TYPE_OPTION_NAME
            );
        };
    }

    private <InferencePlanType extends InferencePlan<InferencePlanType>> InferencePlanType applyInferenceId(
        InferencePlanType inferencePlan,
        Expression inferenceId
    ) {
        if ((inferenceId instanceof Literal && DataType.isString(inferenceId.dataType())) == false) {
            throw new ParsingException(
                inferenceId.source(),
                "Option [{}] must be a valid string, found [{}]",
                InferencePlan.INFERENCE_ID_OPTION_NAME,
                inferenceId.source().text()
            );
        }

        return inferencePlan.withInferenceId(inferenceId);
    }

    public PlanFactory visitSampleCommand(EsqlBaseParser.SampleCommandContext ctx) {
        Source source = source(ctx);
        Object val = expression(ctx.probability).fold(FoldContext.small() /* TODO remove me */);
        if (val instanceof Double probability && probability > 0.0 && probability < 1.0) {
            return input -> new Sample(source, new Literal(source, probability, DataType.DOUBLE), input);
        } else {
            throw new ParsingException(
                source(ctx),
                "invalid value for SAMPLE probability [" + BytesRefs.toString(val) + "], expecting a number between 0 and 1, exclusive"
            );
        }
    }

    @Override
    public LogicalPlan visitPromqlCommand(EsqlBaseParser.PromqlCommandContext ctx) {
        Source source = source(ctx);

        PromqlParams params = parsePromqlParams(ctx, source);

        // TODO: Perform type and value validation
        final String promqlQuery;
        final int promqlStartLine;
        final int promqlStartColumn;
        if (ctx.NAMED_OR_POSITIONAL_PARAM() != null) {
            // PromQL expression supplied as a query parameter, e.g. value=(?query)
            QueryParam param = paramByNameOrPosition(ctx.NAMED_OR_POSITIONAL_PARAM());
            if (param == null) {
                throw new ParsingException(source, "No value found for parameter [{}]", ctx.NAMED_OR_POSITIONAL_PARAM().getText());
            }
            rejectAnyParam(context.params(), anyParamValue(), param, source, ctx.NAMED_OR_POSITIONAL_PARAM().getText());
            if (param.value() instanceof String s) {
                promqlQuery = s;
            } else {
                throw new ParsingException(
                    source,
                    "Parameter [{}] in PromQL expression must be a string",
                    ctx.NAMED_OR_POSITIONAL_PARAM().getText()
                );
            }
            if (promqlQuery.isBlank()) {
                throw new ParsingException(source, "PromQL expression cannot be empty");
            }
            Token paramToken = ctx.NAMED_OR_POSITIONAL_PARAM().getSymbol();
            promqlStartLine = paramToken.getLine();
            promqlStartColumn = paramToken.getCharPositionInLine();
        } else {
            var queryCtx = ctx.promqlQueryPart();
            if (queryCtx == null || queryCtx.isEmpty()) {
                throw new ParsingException(source, "PromQL expression cannot be empty");
            }

            Token startToken = queryCtx.getFirst().start;
            Token stopToken = queryCtx.getLast().stop;
            // copy the query verbatim to avoid missing tokens interpreted by the enclosing lexer
            promqlQuery = source(startToken, stopToken).text();
            if (promqlQuery.isBlank()) {
                throw new ParsingException(source, "PromQL expression cannot be empty");
            }

            promqlStartLine = startToken.getLine();
            promqlStartColumn = startToken.getCharPositionInLine();
        }

        PromqlParser promqlParser = new PromqlParser();
        // The existing PromqlParser is used to parse the inner query
        LogicalPlan promqlPlan = promqlParser.createStatement(
            promqlQuery,
            params.startLiteral(),
            params.endLiteral(),
            promqlStartLine,
            promqlStartColumn,
            context.params(),
            anyParamValue(),
            context.viewName()
        );

        String valueColumnName = getValueColumnName(ctx.valueName(), promqlQuery);
        if (ctx.valueName() != null) {
            warnIfReservedColumnName(source(ctx.valueName()), valueColumnName);
        }

        UnresolvedRelation unresolvedRelation = new UnresolvedRelation(
            source,
            params.indexPattern(),
            false,
            List.of(),
            null,
            SourceCommand.PROMQL
        );

        return new PromqlCommand(
            source,
            unresolvedRelation,
            promqlPlan,
            params.startLiteral(),
            params.endLiteral(),
            params.stepLiteral(),
            params.bucketsLiteral(),
            params.scrapeIntervalLiteral(),
            valueColumnName,
            new UnresolvedTimestamp(source)
        );
    }

    @Override
    public PlanFactory visitDescribeCommand(EsqlBaseParser.DescribeCommandContext ctx) {
        return input -> new Describe(source(ctx), input);
    }

    @Override
    public PlanFactory visitMetricsInfoCommand(EsqlBaseParser.MetricsInfoCommandContext ctx) {
        return input -> {
            Source source = source(ctx);
            return new MetricsInfo(source, InfoCommandPlanUtils.injectDocAttribute(source, input));
        };
    }

    @Override
    public PlanFactory visitTsInfoCommand(EsqlBaseParser.TsInfoCommandContext ctx) {
        return input -> {
            var source = source(ctx);
            return new TsInfo(source, InfoCommandPlanUtils.injectDocAttribute(source, input));
        };
    }

    @Override
    public PlanFactory visitTsCollapseCommand(EsqlBaseParser.TsCollapseCommandContext ctx) {
        Source source = source(ctx);
        return input -> {
            if (input instanceof PromqlCommand pc) {
                // Dimensions aren't known yet: pc.promqlPlan() is an UnresolvedPromqlFunction at parse time
                // and only takes its final shape (e.g. AcrossSeriesAggregate) after ResolvePromqlFunctions.
                // TranslateTimeSeriesCollapse recovers them from the resolved PromqlCommand output.
                // value/step NameIds, by contrast, are minted at PromqlCommand construction and stable across analysis.
                return new TimeSeriesCollapse(source, pc, pc.valueAttribute(), pc.stepAttribute(), List.of());
            }
            throw new ParsingException(source, "TS_COLLAPSE can only appear directly after a PROMQL command");
        };
    }

    private String getValueColumnName(EsqlBaseParser.ValueNameContext ctx, String promqlQuery) {
        if (ctx == null) {
            return promqlQuery;
        } else if (ctx.UNQUOTED_IDENTIFIER() != null) {
            return ctx.UNQUOTED_IDENTIFIER().getText();
        } else if (ctx.QUOTED_IDENTIFIER() != null) {
            return AbstractBuilder.unquote(ctx.QUOTED_IDENTIFIER().getText());
        } else {
            return promqlQuery;
        }
    }

    private PromqlParams parsePromqlParams(EsqlBaseParser.PromqlCommandContext ctx, Source source) {
        Instant time = null;
        Instant start = null;
        Instant end = null;
        Duration step = null;
        Integer buckets = null;
        Duration scrapeInterval = Duration.ofMinutes(1);
        IndexPattern indexPattern = new IndexPattern(source, DEFAULT_PROMQL_INDEX_PATTERN);

        Set<String> paramsSeen = new HashSet<>();
        for (EsqlBaseParser.PromqlParamContext paramCtx : ctx.promqlParam()) {
            var paramNameCtx = paramCtx.name;
            String name = parseParamName(paramCtx.name);
            if (paramsSeen.add(name) == false) {
                throw new ParsingException(source(paramNameCtx), "[{}] already specified", name);
            }
            Source valueSource = source(paramCtx.value);
            switch (name) {
                case TIME -> time = PromqlParserUtils.parseDate(valueSource, parseParamValueString(paramCtx.value));
                case START -> start = PromqlParserUtils.parseDate(valueSource, parseParamValueString(paramCtx.value));
                case END -> end = PromqlParserUtils.parseDate(valueSource, parseParamValueString(paramCtx.value));
                case STEP -> step = parsePositivePromqlDuration(valueSource, parseParamValueString(paramCtx.value), STEP);
                case BUCKETS -> buckets = parsePositiveInteger(valueSource, parseParamValueString(paramCtx.value), BUCKETS);
                case SCRAPE_INTERVAL -> scrapeInterval = parsePositivePromqlDuration(
                    valueSource,
                    parseParamValueString(paramCtx.value),
                    SCRAPE_INTERVAL
                );
                case INDEX -> indexPattern = parseIndexPattern(paramCtx.value);
                default -> {
                    String message = "Unknown parameter [{}]";
                    List<String> similar = StringUtils.findSimilar(name, PROMQL_ALLOWED_PARAMS);
                    if (CollectionUtils.isEmpty(similar) == false) {
                        message += ", did you mean " + (similar.size() == 1 ? "[" + similar.get(0) + "]" : "any of " + similar) + "?";
                    }
                    throw new ParsingException(source(paramNameCtx), message, name);
                }
            }
        }

        // Validation logic for time parameters
        if (time != null) {
            // instant query
            if (step != null || buckets != null || start != null || end != null) {
                throw new ParsingException(
                    source,
                    "Specify either [{}] for instant query or any of [{}], [{}], [{}], [{}] for a range query",
                    TIME,
                    STEP,
                    BUCKETS,
                    START,
                    END
                );
            }
            start = time;
            end = time;
        } else {
            // range query
            if (start != null || end != null) {
                if (start == null || end == null) {
                    throw new ParsingException(
                        source,
                        "Parameters [{}] and [{}] must either both be specified or both be omitted for a range query",
                        START,
                        END
                    );
                }
                if (end.isBefore(start)) {
                    throw new ParsingException(
                        source,
                        "invalid parameter \"end\": end timestamp must not be before start time",
                        end,
                        start
                    );
                }
            }
            if (step != null && buckets != null) {
                throw new ParsingException(source, "Parameters [{}] and [{}] are mutually exclusive for a range query", STEP, BUCKETS);
            }
            if (step == null && buckets == null) {
                buckets = DEFAULT_PROMQL_BUCKETS;
            }
        }
        return new PromqlParams(source, start, end, step, buckets, scrapeInterval, indexPattern);
    }

    private Duration parsePositivePromqlDuration(Source source, String value, String parameterName) {
        Duration parsedValue;
        try {
            parsedValue = Duration.ofSeconds(Integer.parseInt(value));
        } catch (NumberFormatException ignore) {
            try {
                parsedValue = PromqlParserUtils.parseDuration(source, value);
            } catch (ParsingException e) {
                throw new ParsingException(source, "Invalid value [{}] for parameter [{}]", value, parameterName);
            }
        }
        if (parsedValue.isPositive() == false) {
            throw new ParsingException(source, "Invalid value [{}] for parameter [{}], expected a positive duration", value, parameterName);
        }
        return parsedValue;
    }

    private String parseParamName(EsqlBaseParser.PromqlParamNameContext ctx) {
        if (ctx.UNQUOTED_IDENTIFIER() != null) {
            return ctx.UNQUOTED_IDENTIFIER().getText();
        } else if (ctx.QUOTED_IDENTIFIER() != null) {
            return AbstractBuilder.unquote(ctx.QUOTED_IDENTIFIER().getText());
        } else {
            throw new ParsingException(source(ctx), "Parameter name [{}] must be an identifier", ctx.getText());
        }
    }

    private String parseParamValueString(EsqlBaseParser.PromqlParamValueContext ctx) {
        if (ctx.NAMED_OR_POSITIONAL_PARAM() != null) {
            QueryParam param = paramByNameOrPosition(ctx.NAMED_OR_POSITIONAL_PARAM());
            if (param == null) {
                throw new ParsingException(source(ctx), "No value found for parameter [{}]", ctx.NAMED_OR_POSITIONAL_PARAM().getText());
            }
            rejectAnyParam(context.params(), anyParamValue(), param, source(ctx), ctx.NAMED_OR_POSITIONAL_PARAM().getText());
            return param.value().toString();
        } else if (ctx.QUOTED_IDENTIFIER() != null) {
            throw new ParsingException(source(ctx), "Parameter value [{}] must not be a quoted identifier", ctx.getText());
        } else if (ctx.promqlIndexPattern().size() == 1) {
            EsqlBaseParser.PromqlIndexStringContext string = ctx.promqlIndexPattern().getFirst().promqlIndexString();
            if (string != null) {
                if (string.UNQUOTED_SOURCE() != null) {
                    return string.UNQUOTED_SOURCE().getText();
                } else if (string.UNQUOTED_IDENTIFIER() != null) {
                    return string.UNQUOTED_IDENTIFIER().getText();
                } else if (string.QUOTED_STRING() != null) {
                    return AbstractBuilder.unquote(string.QUOTED_STRING().getText());
                }
            }
        }
        throw new ParsingException(source(ctx), "Invalid parameter value [{}]", ctx.getText());
    }

    private IndexPattern parseIndexPattern(EsqlBaseParser.PromqlParamValueContext ctx) {
        if (ctx.NAMED_OR_POSITIONAL_PARAM() != null) {
            QueryParam param = paramByNameOrPosition(ctx.NAMED_OR_POSITIONAL_PARAM());
            if (param == null) {
                throw new ParsingException(source(ctx), "No value found for parameter [{}]", ctx.NAMED_OR_POSITIONAL_PARAM().getText());
            }
            rejectAnyParam(context.params(), anyParamValue(), param, source(ctx), ctx.NAMED_OR_POSITIONAL_PARAM().getText());
            if (param.value() instanceof String s) {
                return new IndexPattern(source(ctx), s);
            }
            throw new ParsingException(source(ctx), "Parameter [{}] for index must be a string", ctx.NAMED_OR_POSITIONAL_PARAM().getText());
        } else if (ctx.promqlIndexPattern().isEmpty()) {
            return new IndexPattern(source(ctx), DEFAULT_PROMQL_INDEX_PATTERN);
        } else {
            return new IndexPattern(source(ctx), visitPromqlIndexPattern(ctx.promqlIndexPattern()));
        }
    }

    private Integer parsePositiveInteger(Source source, String value, String parameterName) {
        int parsedValue;
        try {
            parsedValue = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new ParsingException(source, "Invalid value [{}] for parameter [{}], expected a positive integer", value, parameterName);
        }
        if (parsedValue <= 0) {
            throw new ParsingException(source, "Invalid value [{}] for parameter [{}], expected a positive integer", value, parameterName);
        }
        return parsedValue;
    }

    public PlanFactory visitMmrCommand(EsqlBaseParser.MmrCommandContext ctx) {
        Source source = source(ctx);

        Attribute diversifyField = visitQualifiedName(ctx.diversifyField);
        Expression limitValue = expression(ctx.limitValue);
        Expression queryVector = visitMMRQueryVector(ctx.queryVector);
        MapExpression options = visitCommandNamedParameters(ctx.commandNamedParameters());

        return input -> new MMR(source, input, diversifyField, limitValue, queryVector, options);
    }

    private Expression visitMMRQueryVector(EsqlBaseParser.MmrQueryVectorParamsContext ctx) {
        if (ctx == null || ctx.isEmpty()) {
            return null;
        }

        if (ctx.getChildCount() == 1) {
            if (ctx.getChild(0) instanceof Expression asExpression) {
                return asExpression;
            } else if (ctx instanceof EsqlBaseParser.MmrQueryVectorParameterContext
                || ctx instanceof EsqlBaseParser.MmrQueryVectorExpressionContext) {
                    return expression(ctx.getChild(0));
                }
        }

        throw new ParsingException(source(ctx), "Invalid parameter value for query vector [{}]", ctx.getText());
    }

    /**
     * Container for PromQL command parameters:
     * <ul>
     *     <li>time for instant queries</li>
     *     <li>start/end and one of step or buckets for range queries</li>
     *     <li>scrape_interval for implicit range selector windows</li>
     * </ul>
     * These can be specified in the {@linkplain PromqlCommand PROMQL command} like so:
     * <pre>
     *     # instant query
     *     PROMQL time "2025-10-31T00:00:00Z" (avg(foo))
     *     # range query with explicit start and end
     *     PROMQL start "2025-10-31T00:00:00Z" end "2025-10-31T01:00:00Z" step 1m (avg(foo))
     *     # range query with implicit time bounds, doesn't support calling {@code start()} or {@code end()} functions
     *     PROMQL step 5m (avg(foo))
     * </pre>
     *
     * @see <a href="https://prometheus.io/docs/prometheus/latest/querying/api/#expression-queries">PromQL API documentation</a>
     */
    public record PromqlParams(
        Source source,
        Instant start,
        Instant end,
        Duration step,
        Integer buckets,
        Duration scrapeInterval,
        IndexPattern indexPattern
    ) {

        public Literal startLiteral() {
            if (start == null) {
                return Literal.NULL;
            }
            return Literal.dateTime(source, start);
        }

        public Literal endLiteral() {
            if (end == null) {
                return Literal.NULL;
            }
            return Literal.dateTime(source, end);
        }

        public Literal stepLiteral() {
            if (step == null) {
                return Literal.NULL;
            }
            return Literal.timeDuration(source, step);
        }

        public Literal bucketsLiteral() {
            if (buckets == null) {
                return Literal.NULL;
            }
            return Literal.integer(source, buckets);
        }

        /**
         * Returns the scrape interval as a duration literal.
         */
        public Literal scrapeIntervalLiteral() {
            if (scrapeInterval == null) {
                return Literal.NULL;
            }
            return Literal.timeDuration(source, scrapeInterval);
        }
    }
}
