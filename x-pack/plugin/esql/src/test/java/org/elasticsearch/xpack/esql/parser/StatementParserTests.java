/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.Build;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.capabilities.ConfigurationAware;
import org.elasticsearch.xpack.esql.core.capabilities.UnresolvedException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.EmptyAttribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedMetadataAttributeExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedStar;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedTimestamp;
import org.elasticsearch.xpack.esql.core.expression.predicate.operator.comparison.BinaryComparison;
import org.elasticsearch.xpack.esql.core.tree.Location;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.evaluator.command.RegisteredDomainFunctionBridge;
import org.elasticsearch.xpack.esql.evaluator.command.UriPartsFunctionBridge;
import org.elasticsearch.xpack.esql.evaluator.command.UserAgentFunctionBridge;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.UnresolvedNamePattern;
import org.elasticsearch.xpack.esql.expression.function.DocsV3Support;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FilteredExpression;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchOperator;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToCounter;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToGauge;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToInteger;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.DeferredRegexExpression;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLikeList;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mod;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.PlanJsonLog;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Dissect;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Explain;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Grok;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Lookup;
import org.elasticsearch.xpack.esql.plan.logical.MMR;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegisteredDomain;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedIpLocation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.UriParts;
import org.elasticsearch.xpack.esql.plan.logical.UserAgent;
import org.elasticsearch.xpack.esql.plan.logical.fuse.Fuse;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.common.lucene.BytesRefs.toBytesRef;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.assertEqualsIgnoringIds;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.assumeHighlightImplicitQueryAndFieldsEnabled;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.equalToIgnoringIds;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsConstant;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsIdentifier;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsPattern;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.IdentifierGenerator.Features.CROSS_CLUSTER;
import static org.elasticsearch.xpack.esql.IdentifierGenerator.Features.INDEX_SELECTOR;
import static org.elasticsearch.xpack.esql.IdentifierGenerator.quote;
import static org.elasticsearch.xpack.esql.IdentifierGenerator.randomIndexPattern;
import static org.elasticsearch.xpack.esql.IdentifierGenerator.randomIndexPatterns;
import static org.elasticsearch.xpack.esql.IdentifierGenerator.unquoteIndexPattern;
import static org.elasticsearch.xpack.esql.IdentifierGenerator.without;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTests.withInlinestatsWarning;
import static org.elasticsearch.xpack.esql.core.expression.Literal.FALSE;
import static org.elasticsearch.xpack.esql.core.expression.Literal.TRUE;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizerTests.releaseBuildForInlineStats;
import static org.elasticsearch.xpack.esql.parser.ExpressionBuilder.breakIntoFragments;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;

//@TestLogging(value = "org.elasticsearch.xpack.esql:TRACE", reason = "debug")

/**
 * Only parses a plan and builds an AST/Logical Plan for it.
 * Analysis is not run, so the plan will contain unresolved references.
 * Use this class to test cases where we throw a Parsing exception
 * especially if it is thrown before we get to the Analysis phase
 */
public class StatementParserTests extends AbstractStatementParserTests {

    private static final LogicalPlan PROCESSING_CMD_INPUT = new Row(EMPTY, List.of(new Alias(EMPTY, "a", integer(1))));

    public void testRowCommand() {
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "a", integer(1)), new Alias(EMPTY, "b", integer(2)))),
            query("row a = 1, b = 2")
        );
    }

    public void testRowCommandImplicitFieldName() {
        assertEqualsIgnoringIds(
            new Row(
                EMPTY,
                List.of(new Alias(EMPTY, "1", integer(1)), new Alias(EMPTY, "2", integer(2)), new Alias(EMPTY, "c", integer(3)))
            ),
            query("row 1, 2, c = 3")
        );
    }

    public void testRowCommandLong() {
        assertEqualsIgnoringIds(new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalLong(2147483648L)))), query("row c = 2147483648"));
    }

    public void testRowCommandHugeInt() {
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalUnsignedLong("9223372036854775808")))),
            query("row c = 9223372036854775808")
        );
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalDouble(18446744073709551616.)))),
            query("row c = 18446744073709551616")
        );
    }

    public void testRowCommandHugeNegativeInt() {
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalDouble(-92233720368547758080d)))),
            query("row c = -92233720368547758080")
        );
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalDouble(-18446744073709551616d)))),
            query("row c = -18446744073709551616")
        );
    }

    public void testRowCommandDouble() {
        assertEqualsIgnoringIds(new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalDouble(1.0)))), query("row c = 1.0"));
    }

    public void testRowCommandMultivalueInt() {
        assertEqualsIgnoringIds(new Row(EMPTY, List.of(new Alias(EMPTY, "c", integers(1, 2, -5)))), query("row c = [1, 2, -5]"));
    }

    public void testRowCommandMultivalueLong() {
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalLongs(2147483648L, 2147483649L, -434366649L)))),
            query("row c = [2147483648, 2147483649, -434366649]")
        );
    }

    public void testRowCommandMultivalueLongAndInt() {
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalLongs(2147483648L, 1L)))),
            query("row c = [2147483648, 1]")
        );
    }

    public void testRowCommandMultivalueHugeInts() {
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalDoubles(18446744073709551616., 18446744073709551617.)))),
            query("row c = [18446744073709551616, 18446744073709551617]")
        );
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalUnsignedLongs("9223372036854775808", "9223372036854775809")))),
            query("row c = [9223372036854775808, 9223372036854775809]")
        );
    }

    public void testRowCommandMultivalueHugeIntAndNormalInt() {
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalDoubles(18446744073709551616., 1.0)))),
            query("row c = [18446744073709551616, 1]")
        );
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalUnsignedLongs("9223372036854775808", "1")))),
            query("row c = [9223372036854775808, 1]")
        );
    }

    public void testRowCommandMultivalueDouble() {
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalDoubles(1.0, 2.0, -3.4)))),
            query("row c = [1.0, 2.0, -3.4]")
        );
    }

    public void testRowCommandBoolean() {
        assertEqualsIgnoringIds(new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalBoolean(false)))), query("row c = false"));
    }

    public void testRowCommandMultivalueBoolean() {
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalBooleans(false, true)))),
            query("row c = [false, true]")
        );
    }

    public void testRowCommandString() {
        assertEqualsIgnoringIds(new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalString("chicken")))), query("row c = \"chicken\""));
    }

    public void testRowCommandMultivalueString() {
        assertEqualsIgnoringIds(
            new Row(EMPTY, List.of(new Alias(EMPTY, "c", literalStrings("cat", "dog")))),
            query("row c = [\"cat\", \"dog\"]")
        );
    }

    public void testRowCommandWithEscapedFieldName() {
        assertEqualsIgnoringIds(
            new Row(
                EMPTY,
                List.of(
                    new Alias(EMPTY, "a.b.c", integer(1)),
                    new Alias(EMPTY, "b", integer(2)),
                    new Alias(EMPTY, "@timestamp", Literal.keyword(EMPTY, "2022-26-08T00:00:00"))
                )
            ),
            query("row a.b.c = 1, `b` = 2, `@timestamp`=\"2022-26-08T00:00:00\"")
        );
    }

    public void testCompositeCommand() {
        assertEqualsIgnoringIds(
            new Filter(EMPTY, new Row(EMPTY, List.of(new Alias(EMPTY, "a", integer(1)))), TRUE),
            query("row a = 1 | where true")
        );
    }

    public void testMultipleCompositeCommands() {
        assertEqualsIgnoringIds(
            new Filter(
                EMPTY,
                new Filter(EMPTY, new Filter(EMPTY, new Row(EMPTY, List.of(new Alias(EMPTY, "a", integer(1)))), TRUE), FALSE),
                TRUE
            ),
            query("row a = 1 | where true | where false | where true")
        );
    }

    public void testEval() {
        assertEqualsIgnoringIds(
            new Eval(EMPTY, PROCESSING_CMD_INPUT, List.of(new Alias(EMPTY, "b", attribute("a")))),
            processingCommand("eval b = a")
        );

        assertEqualsIgnoringIds(
            new Eval(
                EMPTY,
                PROCESSING_CMD_INPUT,
                List.of(
                    new Alias(EMPTY, "b", attribute("a")),
                    new Alias(EMPTY, "c", new Add(EMPTY, attribute("a"), integer(1), ConfigurationAware.CONFIGURATION_MARKER))
                )
            ),
            processingCommand("eval b = a, c = a + 1")
        );
    }

    public void testEvalImplicitNames() {
        assertEqualsIgnoringIds(
            new Eval(EMPTY, PROCESSING_CMD_INPUT, List.of(new Alias(EMPTY, "a", attribute("a")))),
            processingCommand("eval a")
        );

        assertEqualsIgnoringIds(
            new Eval(
                EMPTY,
                PROCESSING_CMD_INPUT,
                List.of(
                    new Alias(
                        EMPTY,
                        "fn(a + 1)",
                        new UnresolvedFunction(
                            EMPTY,
                            "fn",
                            List.of(new Add(EMPTY, attribute("a"), integer(1), ConfigurationAware.CONFIGURATION_MARKER))
                        )
                    )
                )
            ),
            processingCommand("eval fn(a + 1)")
        );
    }

    public void testStatsWithGroups() {
        assertEqualsIgnoringIds(
            new Aggregate(
                EMPTY,
                PROCESSING_CMD_INPUT,
                List.of(attribute("c"), attribute("d.e")),
                List.of(
                    new Alias(EMPTY, "b", new UnresolvedFunction(EMPTY, "min", List.of(attribute("a")))),
                    attribute("c"),
                    attribute("d.e")
                )
            ),
            processingCommand("stats b = min(a) by c, d.e")
        );
    }

    public void testStatsWithoutGroups() {
        assertEqualsIgnoringIds(
            new Aggregate(
                EMPTY,
                PROCESSING_CMD_INPUT,
                List.of(),
                List.of(
                    new Alias(EMPTY, "min(a)", new UnresolvedFunction(EMPTY, "min", List.of(attribute("a")))),
                    new Alias(EMPTY, "c", integer(1))
                )
            ),
            processingCommand("stats min(a), c = 1")
        );
    }

    public void testStatsWithoutAggs() {
        assertEqualsIgnoringIds(
            new Aggregate(EMPTY, PROCESSING_CMD_INPUT, List.of(attribute("a")), List.of(attribute("a"))),
            processingCommand("stats by a")
        );
    }

    public void testStatsWithoutAggsOrGroup() {
        expectError("from text | stats", "At least one aggregation or grouping expression required in [stats]");
    }

    public void testAggsWithGroupKeyAsAgg() {
        var queries = new String[] { """
            row a = 1, b = 2
            | stats a by a
            """, """
            row a = 1, b = 2
            | stats a by a
            | sort a
            """, """
            row a = 1, b = 2
            | stats a = a by a
            """, """
            row a = 1, b = 2
            | stats x = a by a
            """ };

        for (String query : queries) {
            expectVerificationError(query, "grouping key [a] already specified in the STATS BY clause");
        }
    }

    public void testStatsWithGroupKeyAndAggFilter() {
        var a = attribute("a");
        var f = new UnresolvedFunction(EMPTY, "min", List.of(a));
        var filter = new Alias(EMPTY, "min(a) where a > 1", new FilteredExpression(EMPTY, f, new GreaterThan(EMPTY, a, integer(1))));
        assertEqualsIgnoringIds(
            new Aggregate(EMPTY, PROCESSING_CMD_INPUT, List.of(a), List.of(filter, a)),
            processingCommand("stats min(a) where a > 1 by a")
        );
    }

    public void testStatsWithGroupKeyAndMixedAggAndFilter() {
        var a = attribute("a");
        var min = new UnresolvedFunction(EMPTY, "min", List.of(a));
        var max = new UnresolvedFunction(EMPTY, "max", List.of(a));
        var avg = new UnresolvedFunction(EMPTY, "avg", List.of(a));
        var min_alias = new Alias(EMPTY, "min", min);

        var max_filter_ex = new Or(
            EMPTY,
            new GreaterThan(EMPTY, new Mod(EMPTY, a, integer(3)), integer(10)),
            new GreaterThan(EMPTY, new Div(EMPTY, a, integer(2)), integer(100))
        );
        var max_filter = new Alias(EMPTY, "max", new FilteredExpression(EMPTY, max, max_filter_ex));

        var avg_filter_ex = new GreaterThan(EMPTY, new Div(EMPTY, a, integer(2)), integer(100));
        var avg_filter = new Alias(EMPTY, "avg", new FilteredExpression(EMPTY, avg, avg_filter_ex));

        assertEqualsIgnoringIds(
            new Aggregate(EMPTY, PROCESSING_CMD_INPUT, List.of(a), List.of(min_alias, max_filter, avg_filter, a)),
            processingCommand("""
                stats
                min = min(a),
                max = max(a) WHERE (a % 3 > 10 OR a / 2 > 100),
                avg = avg(a) WHERE a / 2 > 100
                BY a
                """)
        );
    }

    public void testStatsWithoutGroupKeyMixedAggAndFilter() {
        var a = attribute("a");
        var f = new UnresolvedFunction(EMPTY, "min", List.of(a));
        var filter = new Alias(EMPTY, "min(a) where a > 1", new FilteredExpression(EMPTY, f, new GreaterThan(EMPTY, a, integer(1))));
        assertEqualsIgnoringIds(
            new Aggregate(EMPTY, PROCESSING_CMD_INPUT, List.of(), List.of(filter)),
            processingCommand("stats min(a) where a > 1")
        );
    }

    public void testInlineStatsWithGroups() {
        if (releaseBuildForInlineStats(null)) {
            return;
        }
        for (var cmd : List.of("INLINE STATS", "INLINESTATS")) {
            var query = cmd + " b = MIN(a) BY c, d.e";
            assertThat(
                processingCommand(query),
                equalToIgnoringIds(
                    new InlineStats(
                        EMPTY,
                        new Aggregate(
                            EMPTY,
                            PROCESSING_CMD_INPUT,
                            List.of(attribute("c"), attribute("d.e")),
                            List.of(
                                new Alias(EMPTY, "b", new UnresolvedFunction(EMPTY, "MIN", List.of(attribute("a")))),
                                attribute("c"),
                                attribute("d.e")
                            )
                        )
                    )
                )
            );
        }
    }

    public void testInlineStatsWithoutGroups() {
        if (releaseBuildForInlineStats(null)) {
            return;
        }
        for (var cmd : List.of("INLINE STATS", "INLINESTATS")) {
            var query = cmd + " MIN(a), c = 1";
            assertEqualsIgnoringIds(
                processingCommand(query),
                new InlineStats(
                    EMPTY,
                    new Aggregate(
                        EMPTY,
                        PROCESSING_CMD_INPUT,
                        List.of(),
                        List.of(
                            new Alias(EMPTY, "MIN(a)", new UnresolvedFunction(EMPTY, "MIN", List.of(attribute("a")))),
                            new Alias(EMPTY, "c", integer(1))
                        )
                    )
                )
            );
        }
    }

    @Override
    protected List<String> filteredWarnings() {
        return withInlinestatsWarning(super.filteredWarnings());
    }

    public void testInlineStatsParsing() {
        if (releaseBuildForInlineStats(null)) {
            return;
        }
        expectThrows(
            ParsingException.class,
            containsString("line 1:19: token recognition error at: 'I'"),
            () -> query("FROM foo | INLINE INLINE STATS COUNT(*)")
        );
        expectThrows(
            ParsingException.class,
            containsString("line 1:19: token recognition error at: 'F'"),
            () -> query("FROM foo | INLINE FOO COUNT(*)")
        );
    }

    /*
     * Fork[[]]
     * |_Eval[[fork1[KEYWORD] AS _fork#3]]
     * | \_Limit[11[INTEGER],false]
     * |   \_Filter[:(?a,baz[KEYWORD])]
     * |     \_UnresolvedRelation[foo*]
     * |_Eval[[fork2[KEYWORD] AS _fork#3]]
     * | \_Aggregate[[],[?COUNT[*] AS COUNT(*)#4]]
     * |   \_UnresolvedRelation[foo*]
     * \_Eval[[fork3[KEYWORD] AS _fork#3]]
     *   \_InlineStats[]
     *     \_Aggregate[[],[?COUNT[*] AS COUNT(*)#5]]
     *       \_UnresolvedRelation[foo*]
     */
    public void testInlineStatsWithinFork() {
        if (releaseBuildForInlineStats(null)) {
            return;
        }
        var query = """
            FROM foo*
            | FORK ( WHERE a:"baz" | LIMIT 11 )
                   ( STATS COUNT(*) )
                   ( INLINE STATS COUNT(*) )
            """;
        var plan = query(query);
        var fork = as(plan, Fork.class);
        var subPlans = fork.children();

        // first subplan
        var eval = as(subPlans.get(0), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", literalString("fork1"))));
        var limit = as(eval.child(), Limit.class);
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(11));
        var filter = as(limit.child(), Filter.class);
        var match = (MatchOperator) filter.condition();
        var matchField = (UnresolvedAttribute) match.field();
        assertThat(matchField.name(), equalTo("a"));
        assertThat(match.query().fold(FoldContext.small()), equalTo(toBytesRef("baz")));

        // second subplan
        eval = as(subPlans.get(1), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", literalString("fork2"))));
        var aggregate = as(eval.child(), Aggregate.class);
        assertThat(aggregate.aggregates().size(), equalTo(1));
        var alias = as(aggregate.aggregates().get(0), Alias.class);
        assertThat(alias.name(), equalTo("COUNT(*)"));
        var countFn = as(alias.child(), UnresolvedFunction.class);
        assertThat(countFn.children().get(0), instanceOf(Literal.class));
        assertThat(countFn.children().get(0).fold(FoldContext.small()), equalTo(toBytesRef("*")));

        // third subplan
        eval = as(subPlans.get(2), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", literalString("fork3"))));
        var inlineStats = as(eval.child(), InlineStats.class);
        aggregate = as(inlineStats.child(), Aggregate.class);
        assertThat(aggregate.aggregates().size(), equalTo(1));
        alias = as(aggregate.aggregates().get(0), Alias.class);
        assertThat(alias.name(), equalTo("COUNT(*)"));
        countFn = as(alias.child(), UnresolvedFunction.class);
        assertThat(countFn.children().get(0), instanceOf(Literal.class));
        assertThat(countFn.children().get(0).fold(FoldContext.small()), equalTo(toBytesRef("*")));
    }

    public void testStringAsIndexPattern() {
        List<String> commands = new ArrayList<>();
        commands.add("FROM");
        if (Build.current().isSnapshot()) {
            commands.add("TS");
        }
        for (String command : commands) {
            assertStringAsIndexPattern("foo", command + " \"foo\"");
            assertStringAsIndexPattern("foo,test-*", command + """
                 "foo","test-*"
                """);
            assertStringAsIndexPattern("foo,test-*", command + " foo,test-*");
            assertStringAsIndexPattern("123-test@foo_bar+baz1", command + " 123-test@foo_bar+baz1");
            assertStringAsIndexPattern("foo,test-*,abc", command + """
                 "foo","test-*",abc
                """);
            assertStringAsIndexPattern("foo, test-*, abc, xyz", command + """
                     "foo, test-*, abc, xyz"
                """);
            assertStringAsIndexPattern("foo, test-*, abc, xyz,test123", command + """
                     "foo, test-*, abc, xyz", test123
                """);
            assertStringAsIndexPattern("foo,test,xyz", command + " foo,   test,xyz");
            assertStringAsIndexPattern("<logstash-{now/M{yyyy.MM}}>", command + " <logstash-{now/M{yyyy.MM}}>");
            assertStringAsIndexPattern(
                "<logstash-{now/M{yyyy.MM}}>,<logstash-{now/d{yyyy.MM.dd|+12:00}}>",
                command + " <logstash-{now/M{yyyy.MM}}>, \"<logstash-{now/d{yyyy.MM.dd|+12:00}}>\""
            );
            assertStringAsIndexPattern("<logstash-{now/d{yyyy.MM.dd|+12:00}}>", command + " \"<logstash-{now/d{yyyy.MM.dd|+12:00}}>\"");
            assertStringAsIndexPattern(
                "-<logstash-{now/M{yyyy.MM}}>,-<-logstash-{now/M{yyyy.MM}}>,"
                    + "-<logstash-{now/d{yyyy.MM.dd|+12:00}}>,-<-logstash-{now/d{yyyy.MM.dd|+12:00}}>",
                command
                    + " -<logstash-{now/M{yyyy.MM}}>, -<-logstash-{now/M{yyyy.MM}}>, "
                    + "\"-<logstash-{now/d{yyyy.MM.dd|+12:00}}>\", \"-<-logstash-{now/d{yyyy.MM.dd|+12:00}}>\""
            );
            assertStringAsIndexPattern("foo,test,xyz", command + " \"\"\"foo\"\"\",   test,\"xyz\"");
            assertStringAsIndexPattern("`backtick`,``multiple`back``ticks```", command + " `backtick`, ``multiple`back``ticks```");
            assertStringAsIndexPattern("test,metadata,metaata,.metadata", command + " test,\"metadata\", metaata, .metadata");
            assertStringAsIndexPattern(".dot", command + " .dot");
            String lineNumber = command.equals("FROM") ? "line 1:14: " : "line 1:12: ";
            expectErrorWithLineNumber(
                command + " cluster:\"index|pattern\"",
                " cluster:\"index|pattern\"",
                lineNumber,
                "mismatched input '\"index|pattern\"' expecting UNQUOTED_SOURCE"
            );
            // Entire index pattern is quoted. So it's not a parse error but a semantic error where the index name
            // is invalid.
            expectError(command + " \"*:index|pattern\"", "Invalid index name [index|pattern], must not contain the following characters");
            clusterAndIndexAsIndexPattern(command, "cluster:index");
            clusterAndIndexAsIndexPattern(command, "cluster:.index");
            clusterAndIndexAsIndexPattern(command, "cluster*:index*");
            clusterAndIndexAsIndexPattern(command, "cluster*:<logstash-{now/d}>*");
            clusterAndIndexAsIndexPattern(command, "cluster*:*");
            clusterAndIndexAsIndexPattern(command, "*:index*");
            clusterAndIndexAsIndexPattern(command, "*:*");
            expectError(
                command + " \"cluster:index|pattern\"",
                "Invalid index name [index|pattern], must not contain the following characters"
            );
            expectError(command + " *:\"index|pattern\"", "expecting UNQUOTED_SOURCE");
            if (EsqlCapabilities.Cap.INDEX_COMPONENT_SELECTORS.isEnabled()) {
                assertStringAsIndexPattern("foo::data", command + " foo::data");
                assertStringAsIndexPattern("foo::failures", command + " foo::failures");
                expectErrorWithLineNumber(
                    command + " *,\"-foo\"::data",
                    "*,-foo::data",
                    lineNumber,
                    "mismatched input '::' expecting {<EOF>, '|', ',', 'metadata'}"
                );
                expectErrorWithLineNumber(
                    command + " cluster:\"foo::data\"",
                    " cluster:\"foo::data\"",
                    lineNumber,
                    "mismatched input '\"foo::data\"' expecting UNQUOTED_SOURCE"
                );
                expectErrorWithLineNumber(
                    command + " cluster:\"foo::failures\"",
                    " cluster:\"foo::failures\"",
                    lineNumber,
                    "mismatched input '\"foo::failures\"' expecting UNQUOTED_SOURCE"
                );
                lineNumber = command.equals("FROM") ? "line 1:15: " : "line 1:13: ";
                expectErrorWithLineNumber(
                    command + " *, \"-foo\"::data",
                    " *, \"-foo\"::data",
                    lineNumber,
                    "mismatched input '::' expecting {<EOF>, '|', ',', 'metadata'}"
                );
                assertStringAsIndexPattern("*,-foo::data", command + " *, \"-foo::data\"");
                assertStringAsIndexPattern("*::data", command + " *::data");
                lineNumber = command.equals("FROM") ? "line 1:79: " : "line 1:77: ";
                expectErrorWithLineNumber(
                    command + " \"<logstash-{now/M{yyyy.MM}}>::data,<logstash-{now/d{yyyy.MM.dd|+12:00}}>\"::failures",
                    " \"<logstash-{now/M{yyyy.MM}}>::data,<logstash-{now/d{yyyy.MM.dd|+12:00}}>\"::failures",
                    lineNumber,
                    "mismatched input '::' expecting {<EOF>, '|', ',', 'metadata'}"
                );
                assertStringAsIndexPattern(
                    "<logstash-{now/M{yyyy.MM}}>::data,<logstash-{now/d{yyyy.MM.dd|+12:00}}>::failures",
                    command + " <logstash-{now/M{yyyy.MM}}>::data, \"<logstash-{now/d{yyyy.MM.dd|+12:00}}>::failures\""
                );

                assertStringAsIndexPattern("cluster:foo::data", command + " cluster:foo::data");
                assertStringAsIndexPattern("cluster:foo::failures", command + " cluster:foo::failures");

                assertStringAsIndexPattern("cluster:foo::data", command + " \"cluster:foo::data\"");
                assertStringAsIndexPattern("cluster:foo::failures", command + " \"cluster:foo::failures\"");

                // Wildcards
                assertStringAsIndexPattern("cluster:*::data", command + " cluster:*::data");
                assertStringAsIndexPattern("cluster:*::failures", command + " cluster:*::failures");
                assertStringAsIndexPattern("*:index::data", command + " *:index::data");
                assertStringAsIndexPattern("*:index::failures", command + " *:index::failures");
                assertStringAsIndexPattern("*:index*::data", command + " *:index*::data");
                assertStringAsIndexPattern("*:index*::failures", command + " *:index*::failures");
                assertStringAsIndexPattern("*:*::data", command + " *:*::data");
                assertStringAsIndexPattern("*:*::failures", command + " *:*::failures");
                assertStringAsIndexPattern("cluster:*::data", command + " \"cluster:*::data\"");
                assertStringAsIndexPattern("cluster:*::failures", command + " \"cluster:*::failures\"");
                assertStringAsIndexPattern("*:index::data", command + " \"*:index::data\"");
                assertStringAsIndexPattern("*:index::failures", command + " \"*:index::failures\"");
                assertStringAsIndexPattern("*:index*::data", command + " \"*:index*::data\"");
                assertStringAsIndexPattern("*:index*::failures", command + " \"*:index*::failures\"");
                assertStringAsIndexPattern("*:*::data", command + " \"*:*::data\"");
                assertStringAsIndexPattern("*:*::failures", command + " \"*:*::failures\"");
            }
        }
    }

    private void clusterAndIndexAsIndexPattern(String command, String clusterAndIndex) {
        assertStringAsIndexPattern(clusterAndIndex, command + " " + clusterAndIndex);
        assertStringAsIndexPattern(clusterAndIndex, command + " \"" + clusterAndIndex + "\"");
    }

    public void testStringAsLookupIndexPattern() {
        assumeTrue("requires snapshot build", Build.current().isSnapshot());
        assertStringAsLookupIndexPattern("foo", "ROW x = 1 | LOOKUP_🐔 \"foo\" ON j");
        assertStringAsLookupIndexPattern("test-*", """
            ROW x = 1 | LOOKUP_🐔 "test-*" ON j
            """);
        assertStringAsLookupIndexPattern("test-*", "ROW x = 1 | LOOKUP_🐔 test-* ON j");
        assertStringAsLookupIndexPattern("123-test@foo_bar+baz1", "ROW x = 1 | LOOKUP_🐔 123-test@foo_bar+baz1 ON j");
        assertStringAsLookupIndexPattern("foo, test-*, abc, xyz", """
            ROW x = 1 | LOOKUP_🐔     "foo, test-*, abc, xyz"  ON j
            """);
        assertStringAsLookupIndexPattern("<logstash-{now/M{yyyy.MM}}>", "ROW x = 1 | LOOKUP_🐔 <logstash-{now/M{yyyy.MM}}> ON j");
        assertStringAsLookupIndexPattern(
            "<logstash-{now/d{yyyy.MM.dd|+12:00}}>",
            "ROW x = 1 | LOOKUP_🐔 \"<logstash-{now/d{yyyy.MM.dd|+12:00}}>\" ON j"
        );

        assertStringAsLookupIndexPattern("foo", "ROW x = 1 | LOOKUP_🐔 \"\"\"foo\"\"\" ON j");
        assertStringAsLookupIndexPattern("`backtick`", "ROW x = 1 | LOOKUP_🐔 `backtick` ON j");
        assertStringAsLookupIndexPattern("``multiple`back``ticks```", "ROW x = 1 | LOOKUP_🐔 ``multiple`back``ticks``` ON j");
        assertStringAsLookupIndexPattern(".dot", "ROW x = 1 | LOOKUP_🐔 .dot ON j");
        clusterAndIndexAsLookupIndexPattern("cluster:index");
        clusterAndIndexAsLookupIndexPattern("cluster:.index");
        clusterAndIndexAsLookupIndexPattern("cluster*:index*");
        clusterAndIndexAsLookupIndexPattern("cluster*:*");
        clusterAndIndexAsLookupIndexPattern("*:index*");
        clusterAndIndexAsLookupIndexPattern("*:*");
    }

    private void clusterAndIndexAsLookupIndexPattern(String clusterAndIndex) {
        assertStringAsLookupIndexPattern(clusterAndIndex, "ROW x = 1 | LOOKUP_🐔 " + clusterAndIndex + " ON j");
        assertStringAsLookupIndexPattern(clusterAndIndex, "ROW x = 1 | LOOKUP_🐔 \"" + clusterAndIndex + "\"" + " ON j");
    }

    public void testInvalidCharacterInIndexPattern() {
        Map<String, String> commands = new HashMap<>();
        commands.put("FROM {}", "line 1:6: ");
        if (Build.current().isSnapshot()) {
            commands.put("TS {}", "line 1:4: ");
            commands.put("ROW x = 1 | LOOKUP_🐔 {} ON j", "line 1:22: ");
        }
        String lineNumber;
        for (String command : commands.keySet()) {
            lineNumber = commands.get(command);
            expectInvalidIndexNameErrorWithLineNumber(command, "index|pattern", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "index pattern", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "index#pattern", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "index?pattern", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "index>pattern", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "index<pattern", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "index/pattern", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "_indexpattern", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "+indexpattern", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "..", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "+<logstash-{now/d}>", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "_<logstash-{now/d}>", lineNumber);
            expectInvalidIndexNameErrorWithLineNumber(command, "index\\pattern", lineNumber, "index\\pattern");
            expectInvalidIndexNameErrorWithLineNumber(command, "\"index\\\\pattern\"", lineNumber, "index\\pattern");
            expectInvalidIndexNameErrorWithLineNumber(command, "\"--indexpattern\"", lineNumber, "-indexpattern");
            expectInvalidIndexNameErrorWithLineNumber(command, "--indexpattern", lineNumber, "-indexpattern");
            expectInvalidIndexNameErrorWithLineNumber(command, "<--logstash-{now/M{yyyy.MM}}>", lineNumber, "-logstash-");
            expectInvalidIndexNameErrorWithLineNumber(
                command,
                "\"--<logstash-{now/M{yyyy.MM}}>\"",
                lineNumber,
                "-<logstash-{now/M{yyyy.MM}}>"
            );
            expectInvalidIndexNameErrorWithLineNumber(command, "<logstash#{now/d}>", lineNumber, "logstash#");
            expectInvalidIndexNameErrorWithLineNumber(command, "\"<logstash#{now/d}>\"", lineNumber, "logstash#");
            expectInvalidIndexNameErrorWithLineNumber(command, "<<logstash{now/d}>>", lineNumber, "<logstash");
            expectInvalidIndexNameErrorWithLineNumber(command, "\"<<logstash{now/d}>>\"", lineNumber, "<logstash");
            expectInvalidIndexNameErrorWithLineNumber(command, "<<logstash<{now/d}>>>", lineNumber, "<logstash<");
            expectInvalidIndexNameErrorWithLineNumber(command, "\"<<logstash<{now/d}>>>\"", lineNumber, "<logstash<");
            expectInvalidIndexNameErrorWithLineNumber(command, "\"-<logstash- {now/d{yyyy.MM.dd|+12:00}}>\"", lineNumber, "logstash- ");
            if (EsqlCapabilities.Cap.INDEX_COMPONENT_SELECTORS.isEnabled() && command.contains("LOOKUP_🐔") == false) {
                expectInvalidIndexNameErrorWithLineNumber(command, "index::dat", lineNumber);
                expectInvalidIndexNameErrorWithLineNumber(command, "index::failure", lineNumber);

                // Index pattern cannot be quoted if cluster string is present.
                expectErrorWithLineNumber(
                    command,
                    "cluster:\"foo\"::data",
                    command.startsWith("FROM") ? "line 1:14: " : "line 1:12: ",
                    "mismatched input '\"foo\"' expecting UNQUOTED_SOURCE"
                );
                expectErrorWithLineNumber(
                    command,
                    "cluster:\"foo\"::failures",
                    command.startsWith("FROM") ? "line 1:14: " : "line 1:12: ",
                    "mismatched input '\"foo\"' expecting UNQUOTED_SOURCE"
                );

                // Index pattern cannot be clubbed together with cluster string without including selector if present
                int parseLineNumber = 6;
                if (command.startsWith("TS")) {
                    parseLineNumber = 4;
                }

                expectDoubleColonErrorWithLineNumber(command, "\"cluster:foo\"::data", parseLineNumber + 13);
                expectDoubleColonErrorWithLineNumber(command, "\"cluster:foo\"::failures", parseLineNumber + 13);

                // Too many colons
                expectInvalidIndexNameErrorWithLineNumber(command, "\"index:::data\"", lineNumber, "index:", "must not contain ':'");
                expectInvalidIndexNameErrorWithLineNumber(
                    command,
                    "\"index::::data\"",
                    lineNumber,
                    "index::::data",
                    "Invalid usage of :: separator, only one :: separator is allowed per expression"
                );

                expectErrorWithLineNumber(
                    command,
                    "cluster:\"index,index2\"::failures",
                    command.startsWith("FROM") ? "line 1:14: " : "line 1:12: ",
                    "mismatched input '\"index,index2\"' expecting UNQUOTED_SOURCE"
                );
            }
        }

        // comma separated indices, with exclusions
        // Invalid index names after removing exclusion fail, when there is no index name with wildcard before it
        for (String command : commands.keySet()) {
            if (command.contains("LOOKUP_🐔") || command.contains("TS")) {
                continue;
            }

            lineNumber = command.contains("FROM") ? "line 1:20: " : "line 1:23: ";
            expectInvalidIndexNameErrorWithLineNumber(command, "indexpattern, --indexpattern", lineNumber, "-indexpattern");
            expectInvalidIndexNameErrorWithLineNumber(command, "indexpattern, \"--indexpattern\"", lineNumber, "-indexpattern");
            expectInvalidIndexNameErrorWithLineNumber(command, "\"indexpattern, --indexpattern\"", commands.get(command), "-indexpattern");
            expectInvalidIndexNameErrorWithLineNumber(command, "\"- , -\"", commands.get(command), "", "must not be empty");
            expectInvalidIndexNameErrorWithLineNumber(command, "\"indexpattern,-\"", commands.get(command), "", "must not be empty");
            clustersAndIndices(command, "indexpattern", "*-");
            clustersAndIndices(command, "indexpattern", "-indexpattern");
            if (EsqlCapabilities.Cap.INDEX_COMPONENT_SELECTORS.isEnabled()) {
                expectInvalidIndexNameErrorWithLineNumber(
                    command,
                    "indexpattern, --index::data",
                    lineNumber,
                    "-index",
                    "must not start with '_', '-', or '+'"
                );
                expectErrorWithLineNumber(
                    command,
                    "indexpattern, \"--index\"::data",
                    "line 1:29: ",
                    "mismatched input '::' expecting {<EOF>, '|', ',', 'metadata'}"
                );
                expectInvalidIndexNameErrorWithLineNumber(
                    command,
                    "\"indexpattern, --index::data\"",
                    commands.get(command),
                    "-index",
                    "must not start with '_', '-', or '+'"
                );
            }
        }

        // Invalid index names, except invalid DateMath, are ignored if there is an index name with wildcard before it
        String dateMathError = "unit [D] not supported for date math [/D]";
        for (String command : commands.keySet()) {
            if (command.contains("LOOKUP_🐔") || command.contains("TS")) {
                continue;
            }
            lineNumber = command.contains("FROM") ? "line 1:9: " : "line 1:12: ";
            String indexStarLineNumber = command.contains("FROM") ? "line 1:14: " : "line 1:17: ";
            clustersAndIndices(command, "*", "-index#pattern");
            clustersAndIndices(command, "index*", "-index#pattern");
            clustersAndIndices(command, "*", "-<--logstash-{now/M{yyyy.MM}}>");
            clustersAndIndices(command, "index*", "-<--logstash#-{now/M{yyyy.MM}}>");
            expectInvalidIndexNameErrorWithLineNumber(command, "*, index#pattern", lineNumber, "index#pattern", "must not contain '#'");
            expectInvalidIndexNameErrorWithLineNumber(
                command,
                "index*, index#pattern",
                indexStarLineNumber,
                "index#pattern",
                "must not contain '#'"
            );
            expectDateMathErrorWithLineNumber(command, "cluster*:<logstash-{now/D}*>", commands.get(command), dateMathError);
            expectDateMathErrorWithLineNumber(command, "*, \"-<-logstash-{now/D}>\"", lineNumber, dateMathError);
            expectDateMathErrorWithLineNumber(command, "*, -<-logstash-{now/D}>", lineNumber, dateMathError);
            expectDateMathErrorWithLineNumber(command, "\"*, -<-logstash-{now/D}>\"", commands.get(command), dateMathError);
            expectDateMathErrorWithLineNumber(command, "\"*, -<-logst:ash-{now/D}>\"", commands.get(command), dateMathError);
            if (EsqlCapabilities.Cap.INDEX_COMPONENT_SELECTORS.isEnabled()) {
                clustersAndIndices(command, "*", "-index::data");
                clustersAndIndices(command, "*", "-index::failures");
                clustersAndIndices(command, "*", "-index*pattern::data");
                clustersAndIndices(command, "*", "-index*pattern::failures");

                // This is by existing design: refer to the comment in IdentifierBuilder#resolveAndValidateIndex() in the last
                // catch clause. If there's an index with a wildcard before an invalid index, we don't error out.
                clustersAndIndices(command, "index*", "-index#pattern::data");
                clustersAndIndices(command, "*", "-<--logstash-{now/M{yyyy.MM}}>::data");
                clustersAndIndices(command, "index*", "-<--logstash#-{now/M{yyyy.MM}}>::data");

                expectError(command + "index1,<logstash-{now+-/d}>", "unit [-] not supported for date math [+-/d]");

                // Throw on invalid date math
                expectDateMathErrorWithLineNumber(
                    command,
                    "*, \"-<-logstash-{now/D}>\"::data",
                    "line 1:31: ",
                    "mismatched input '::' expecting {<EOF>, '|', ',', 'metadata'}"
                );
                expectDateMathErrorWithLineNumber(command, "*, -<-logstash-{now/D}>::data", lineNumber, dateMathError);
                // Check that invalid selectors throw (they're resolved first in /_search, and always validated)
                expectInvalidIndexNameErrorWithLineNumber(
                    command,
                    "*, -index::garbage",
                    lineNumber,
                    "-index::garbage",
                    "invalid usage of :: separator, [garbage] is not a recognized selector"
                );
                expectInvalidIndexNameErrorWithLineNumber(
                    command,
                    "index*, -index::garbage",
                    indexStarLineNumber,
                    "-index::garbage",
                    "invalid usage of :: separator, [garbage] is not a recognized selector"
                );
                expectInvalidIndexNameErrorWithLineNumber(
                    command,
                    "*, -<logstash-{now/M{yyyy.MM}}>::garbage",
                    lineNumber,
                    "-<logstash-{now/M{yyyy.MM}}>::garbage",
                    "invalid usage of :: separator, [garbage] is not a recognized selector"
                );
                expectInvalidIndexNameErrorWithLineNumber(
                    command,
                    "index*, -<logstash-{now/M{yyyy.MM}}>::garbage",
                    indexStarLineNumber,
                    "-<logstash-{now/M{yyyy.MM}}>::garbage",
                    "invalid usage of :: separator, [garbage] is not a recognized selector"
                );
                // Invalid selectors will throw validation errors before invalid date math
                expectInvalidIndexNameErrorWithLineNumber(
                    command,
                    "\"*, -<-logstash-{now/D}>::d\"",
                    commands.get(command),
                    "-<-logstash-{now/D}>::d",
                    "invalid usage of :: separator, [d] is not a recognized selector"
                );
                expectInvalidIndexNameErrorWithLineNumber(
                    command,
                    "\"*, -<-logstash-{now/D}>::\"",
                    commands.get(command),
                    "-<-logstash-{now/D}>::",
                    "invalid usage of :: separator, [] is not a recognized selector"
                );
            }
        }
    }

    private void clustersAndIndices(String command, String indexString1, String indexString2) {
        assertEqualsIgnoringIds(unresolvedRelation(indexString1 + "," + indexString2), query(command, indexString1 + ", " + indexString2));
        assertEqualsIgnoringIds(
            unresolvedRelation(indexString1 + "," + indexString2),
            query(command, indexString1 + ", \"" + indexString2 + "\"")
        );
        assertEqualsIgnoringIds(
            unresolvedRelation(indexString1 + ", " + indexString2),
            query(command, "\"" + indexString1 + ", " + indexString2 + "\"")
        );
    }

    /** Regression test for <a href="https://github.com/elastic/elasticsearch/issues/146073">#146073</a>. */
    public void testWildcardPatternWithReservedPrefixChar() {
        List<String> commands = new ArrayList<>();
        commands.add("FROM");
        if (Build.current().isSnapshot()) {
            commands.add("TS");
        }
        for (String command : commands) {
            assertStringAsIndexPattern("*_logs", command + " *_logs");
            assertStringAsIndexPattern("*+logs", command + " *+logs");
            assertStringAsIndexPattern("**_logs", command + " **_logs");
            assertStringAsIndexPattern("foo*_logs", command + " foo*_logs");
            assertStringAsIndexPattern("*_logs,*_metrics", command + " *_logs,*_metrics");
            assertStringAsIndexPattern("cluster:*_logs", command + " cluster:*_logs");
            if (EsqlCapabilities.Cap.INDEX_COMPONENT_SELECTORS.isEnabled()) {
                assertStringAsIndexPattern("*_logs::data", command + " *_logs::data");
            }

            String lineNumber = command.equals("FROM") ? "line 1:6: " : "line 1:4: ";
            expectError(command + " _logs*", lineNumber + "Invalid index name [_logs], must not start with '_', '-', or '+'");
            expectError(command + " _*logs", lineNumber + "Invalid index name [_logs], must not start with '_', '-', or '+'");
            expectError(command + " +logs*", lineNumber + "Invalid index name [+logs], must not start with '_', '-', or '+'");
        }
    }

    public void testInvalidQuotingAsFromIndexPattern() {
        expectError("FROM \"foo", ": token recognition error at: '\"foo'");
        expectError("FROM \"foo | LIMIT 1", ": token recognition error at: '\"foo | LIMIT 1'");
        expectError("FROM \"\"\"foo", ": token recognition error at: '\"foo'");

        expectError("FROM foo\"", ": token recognition error at: '\"'");
        expectError("FROM foo\" | LIMIT 2", ": token recognition error at: '\" | LIMIT 2'");
        expectError("FROM foo\"\"\"", ": token recognition error at: '\"'");

        expectError("FROM \"foo\"bar\"", ": token recognition error at: '\"'");
        expectError("FROM \"foo\"\"bar\"", ": extraneous input '\"bar\"' expecting <EOF>");

        expectError("FROM \"\"\"foo\"\"\"bar\"\"\"", ": mismatched input 'bar' expecting {<EOF>, '|', ',', 'metadata'}");
        expectError("FROM \"\"\"foo\"\"\"\"\"\"bar\"\"\"", ": mismatched input '\"bar\"' expecting {<EOF>, '|', ',', 'metadata'}");
    }

    public void testInvalidQuotingAsLookupIndexPattern() {
        assumeTrue("requires snapshot builds", Build.current().isSnapshot());
        expectError("ROW x = 1 | LOOKUP_🐔 \"foo ON j", ": token recognition error at: '\"foo ON j'");
        expectError("ROW x = 1 | LOOKUP_🐔 \"\"\"foo ON j", ": token recognition error at: '\"foo ON j'");

        expectError("ROW x = 1 | LOOKUP_🐔 foo\" ON j", ": token recognition error at: '\" ON j'");
        expectError("ROW x = 1 | LOOKUP_🐔 foo\"\"\" ON j", ": token recognition error at: '\" ON j'");

        expectError("ROW x = 1 | LOOKUP_🐔 \"foo\"bar\" ON j", ": token recognition error at: '\" ON j'");
        expectError("ROW x = 1 | LOOKUP_🐔 \"foo\"\"bar\" ON j", ": extraneous input '\"bar\"' expecting 'on'");

        expectError("ROW x = 1 | LOOKUP_🐔 \"\"\"foo\"\"\"bar\"\"\" ON j", ": mismatched input 'bar' expecting 'on'");
        expectError("ROW x = 1 | LOOKUP_🐔 \"\"\"foo\"\"\"\"\"\"bar\"\"\" ON j", ": mismatched input '\"bar\"' expecting 'on'");
    }

    public void testIdentifierAsFieldName() {
        String[] operators = new String[] { "==", "!=", ">", "<", ">=", "<=" };
        Class<?>[] expectedOperators = new Class<?>[] {
            Equals.class,
            Not.class,
            GreaterThan.class,
            LessThan.class,
            GreaterThanOrEqual.class,
            LessThanOrEqual.class };
        String[] identifiers = new String[] { "abc", "`abc`", "ab_c", "a.b.c", "@a", "a.@b", "`a@b.c`" };
        String[] expectedIdentifiers = new String[] { "abc", "abc", "ab_c", "a.b.c", "@a", "a.@b", "a@b.c" };
        LogicalPlan where;
        for (int i = 0; i < operators.length; i++) {
            for (int j = 0; j < identifiers.length; j++) {
                where = processingCommand("where " + identifiers[j] + operators[i] + "123");
                assertThat(where, instanceOf(Filter.class));
                Filter filter = (Filter) where;
                assertThat(filter.children().size(), equalTo(1));
                assertThat(filter.condition(), instanceOf(expectedOperators[i]));
                BinaryComparison comparison;
                if (filter.condition() instanceof Not not) {
                    assertThat(not.children().get(0), instanceOf(Equals.class));
                    comparison = (BinaryComparison) (not.children().get(0));
                } else {
                    comparison = (BinaryComparison) filter.condition();
                }
                assertThat(comparison.left(), instanceOf(UnresolvedAttribute.class));
                assertThat(((UnresolvedAttribute) comparison.left()).name(), equalTo(expectedIdentifiers[j]));
                assertThat(comparison.right(), instanceOf(Literal.class));
                assertThat(((Literal) comparison.right()).value(), equalTo(123));
                assertThat(filter.child(), equalToIgnoringIds(PROCESSING_CMD_INPUT));
            }
        }
    }

    public void testBooleanLiteralCondition() {
        LogicalPlan where = processingCommand("where true");
        assertThat(where, instanceOf(Filter.class));
        Filter w = (Filter) where;
        assertThat(w.child(), equalToIgnoringIds(PROCESSING_CMD_INPUT));
        assertThat(w.condition(), equalTo(TRUE));
    }

    public void testBasicLimitCommand() {
        LogicalPlan plan = query("from text | where true | limit 5");
        assertThat(plan, instanceOf(Limit.class));
        Limit limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(5));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Filter.class));
        assertThat(limit.children().get(0).children().size(), equalTo(1));
        assertThat(limit.children().get(0).children().get(0), instanceOf(UnresolvedRelation.class));
    }

    public void testLimitBy() {
        LogicalPlan plan = query("""
                FROM foo
                | SORT @timestamp DESC
                | LIMIT 10 BY hostname, @timestamp / 10
            """);
        assertThat(plan, instanceOf(LimitBy.class));
        LimitBy limitBy = (LimitBy) plan;
        assertThat(limitBy.limitPerGroup(), instanceOf(Literal.class));
        assertThat(((Literal) limitBy.limitPerGroup()).value(), equalTo(10));

        assertThat(limitBy.groupings().size(), equalTo(2));
        assertThat(limitBy.groupings().get(0), instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) limitBy.groupings().get(0)).name(), equalTo("hostname"));
        assertThat(limitBy.groupings().get(1), instanceOf(Div.class));
        Div divExpr = (Div) limitBy.groupings().get(1);
        assertThat(divExpr.left(), instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) divExpr.left()).name(), equalTo("@timestamp"));
        assertThat(divExpr.right(), instanceOf(Literal.class));
        assertThat(((Literal) divExpr.right()).value(), equalTo(10));

        assertThat(limitBy.child(), instanceOf(OrderBy.class));
        OrderBy orderBy = (OrderBy) limitBy.child();
        assertThat(orderBy.expressionsResolved(), equalTo(false));

        var orders = orderBy.order();
        assertThat(orders.size(), equalTo(1));
        assertThat(orders.getFirst(), instanceOf(Order.class));
        Expression order = orders.getFirst().child();
        assertThat(order, instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) order).name(), equalTo("@timestamp"));

        LogicalPlan relation = orderBy.child();
        assertThat(relation, instanceOf(UnresolvedRelation.class));
        assertThat(((UnresolvedRelation) relation).indexPattern().indexPattern(), equalTo("foo"));
    }

    public void testLimitByQualifiedName() {
        assumeTrue("Requires qualifier support", EsqlCapabilities.Cap.NAME_QUALIFIERS.isEnabled());
        LogicalPlan plan = query("""
                FROM foo
                | SORT @timestamp DESC
                | LIMIT 10 BY [foo].[hostname]
            """);
        assertThat(plan, instanceOf(LimitBy.class));
        LimitBy limitBy = (LimitBy) plan;
        assertThat(limitBy.limitPerGroup(), instanceOf(Literal.class));
        assertThat(((Literal) limitBy.limitPerGroup()).value(), equalTo(10));

        assertThat(limitBy.groupings(), everyItem(instanceOf(UnresolvedAttribute.class)));
        assertThat(limitBy.groupings().size(), equalTo(1));
        UnresolvedAttribute groupKey = (UnresolvedAttribute) limitBy.groupings().getFirst();
        assertThat(groupKey.qualifier(), equalTo("foo"));
        assertThat(groupKey.name(), equalTo("hostname"));

        assertThat(limitBy.child(), instanceOf(OrderBy.class));
        OrderBy orderBy = (OrderBy) limitBy.child();
        assertThat(orderBy.expressionsResolved(), equalTo(false));

        var orders = orderBy.order();
        assertThat(orders.size(), equalTo(1));
        assertThat(orders.getFirst(), instanceOf(Order.class));
        Expression order = orders.getFirst().child();
        assertThat(order, instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) order).name(), equalTo("@timestamp"));

        LogicalPlan relation = orderBy.child();
        assertThat(relation, instanceOf(UnresolvedRelation.class));
        assertThat(((UnresolvedRelation) relation).indexPattern().indexPattern(), equalTo("foo"));
    }

    public void testLimitByNegativeValue() {
        expectThrows(
            ParsingException.class,
            containsString("value of [LIMIT -1 BY languages] must be a non negative integer, found value [-1] type [integer]"),
            () -> query("""
                FROM foo
                | LIMIT -1 BY languages
                """)
        );
    }

    public void testLimitByExpressionForN() {
        expectThrows(ParsingException.class, containsString("mismatched input '*'"), () -> query("""
            FROM foo
            | LIMIT -1 * 42 BY languages
            """));

        expectThrows(ParsingException.class, containsString("mismatched input '*'"), () -> query("""
            FROM foo
            | LIMIT -1 * -42 BY languages
            """));

        expectThrows(ParsingException.class, containsString("mismatched input '+'"), () -> query("""
            FROM foo
            | LIMIT -1 + 5 BY languages
            """));
    }

    public void testDedup() {
        LogicalPlan plan = query("FROM foo | DEDUP");
        Dedup dedup = as(plan, Dedup.class);
        UnresolvedRelation relation = as(dedup.child(), UnresolvedRelation.class);
        assertThat(relation.indexPattern().indexPattern(), equalTo("foo"));
    }

    public void testDedupAfterProcessingCommands() {
        LogicalPlan plan = query("FROM foo | EVAL x = a + 1 | WHERE b > 0 | DEDUP");
        Dedup dedup = as(plan, Dedup.class);
        as(dedup.child(), Filter.class);
    }

    public void testDedupChained() {
        LogicalPlan plan = query("FROM foo | DEDUP | LIMIT 10");
        Limit limit = as(plan, Limit.class);
        as(limit.child(), Dedup.class);
    }

    public void testDedupOnRow() {
        assertEqualsIgnoringIds(new Dedup(EMPTY, PROCESSING_CMD_INPUT), processingCommand("DEDUP"));
    }

    public void testDedupRejectsArguments() {
        expectThrows(ParsingException.class, containsString("extraneous input 'a' expecting"), () -> query("FROM foo | DEDUP a"));
        expectThrows(ParsingException.class, containsString("extraneous input '*' expecting"), () -> query("FROM foo | DEDUP *"));
    }

    public void testHighlightOnFields() {
        LogicalPlan plan = query("FROM foo | HIGHLIGHT \"elasticsearch\" ON title, body");
        Highlight highlight = as(plan, Highlight.class);
        assertThat(highlight.prefix(), equalTo("highlight_"));
        Literal q = as(highlight.query(), Literal.class);
        assertThat(BytesRefs.toString(q.value()), equalTo("elasticsearch"));
        assertThat(highlight.fields().size(), equalTo(2));
        assertThat(((UnresolvedAttribute) highlight.fields().get(0)).name(), equalTo("title"));
        assertThat(((UnresolvedAttribute) highlight.fields().get(1)).name(), equalTo("body"));
        assertThat(highlight.options(), nullValue());
        UnresolvedRelation relation = as(highlight.child(), UnresolvedRelation.class);
        assertThat(relation.indexPattern().indexPattern(), equalTo("foo"));
    }

    public void testBareHighlight() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = as(query("FROM foo | HIGHLIGHT"), Highlight.class);
        assertThat(highlight.query(), nullValue());
        assertTrue(highlight.fields().isEmpty());
        assertTrue(highlight.derivedFields());
        assertThat(highlight.prefix(), equalTo(Highlight.DEFAULT_PREFIX));
    }

    public void testHighlightOnFieldsWithoutQuery() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = as(query("FROM foo | HIGHLIGHT ON title, body"), Highlight.class);
        assertThat(highlight.query(), nullValue());
        assertThat(highlight.fields(), hasSize(2));
        assertThat(((UnresolvedAttribute) highlight.fields().get(0)).name(), equalTo("title"));
        assertThat(((UnresolvedAttribute) highlight.fields().get(1)).name(), equalTo("body"));
        assertFalse(highlight.derivedFields());
    }

    public void testHighlightQueryWithoutOnFields() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = as(query("FROM foo | HIGHLIGHT \"fox\""), Highlight.class);
        assertThat(highlight.query(), instanceOf(Literal.class));
        assertTrue(highlight.fields().isEmpty());
        assertTrue(highlight.derivedFields());
    }

    public void testHighlightOnStar() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = as(query("FROM foo | HIGHLIGHT ON *"), Highlight.class);
        assertThat(highlight.query(), nullValue());
        assertThat(highlight.fields(), hasSize(1));
        assertThat(highlight.fields().getFirst(), instanceOf(UnresolvedStar.class));
        assertTrue(highlight.derivedFields());
    }

    public void testHighlightRejectsOnNamePattern() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        expectThrows(
            ParsingException.class,
            containsString("Invalid pattern [title*] in HIGHLIGHT ON, expected field names or [*]"),
            () -> query("FROM foo | HIGHLIGHT ON title*")
        );
    }

    public void testHighlightRejectsStarCombinedWithFields() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        expectThrows(
            ParsingException.class,
            containsString("HIGHLIGHT ON [*] cannot be combined with other fields"),
            () -> query("FROM foo | HIGHLIGHT ON title, *")
        );
    }

    public void testHighlightCustomPrefix() {
        LogicalPlan plan = query("FROM foo | HIGHLIGHT prefix = \"h_\" MATCH(title, \"x\") ON title, body");
        Highlight highlight = as(plan, Highlight.class);
        assertThat(highlight.prefix(), equalTo("h_"));
        assertThat(as(highlight.query(), UnresolvedFunction.class).name(), equalTo("MATCH"));
        List<String> generated = highlight.generatedAttributes().stream().map(NamedExpression::name).toList();
        assertThat(generated, equalTo(List.of("h_title", "h_body")));
    }

    public void testHighlightEmptyPrefixParses() {
        // Empty prefix overwrites the source column name.
        LogicalPlan plan = query("FROM foo | HIGHLIGHT prefix = \"\" \"elasticsearch\" ON content");
        Highlight highlight = as(plan, Highlight.class);
        assertThat(highlight.prefix(), equalTo(""));
        List<String> generated = highlight.generatedAttributes().stream().map(NamedExpression::name).toList();
        assertThat(generated, equalTo(List.of("content")));
    }

    public void testHighlightFieldNamedPrefix() {
        LogicalPlan plan = query("FROM foo | HIGHLIGHT \"elasticsearch\" ON prefix");
        Highlight highlight = as(plan, Highlight.class);
        assertThat(highlight.prefix(), equalTo("highlight_"));
        assertThat(((UnresolvedAttribute) highlight.fields().get(0)).name(), equalTo("prefix"));
        List<String> generated = highlight.generatedAttributes().stream().map(NamedExpression::name).toList();
        assertThat(generated, equalTo(List.of("highlight_prefix")));
    }

    public void testPrefixIsNotAReservedKeyword() {
        as(query("FROM foo | EVAL prefix = 1"), Eval.class);
        as(query("FROM foo | STATS x = COUNT(*) BY prefix"), Aggregate.class);
        as(query("ROW prefix = 1"), Row.class);
        as(query("FROM foo | KEEP prefix"), Keep.class);
        as(query("FROM foo | WHERE prefix > 0"), Filter.class);
    }

    public void testHighlightRejectsUnknownModifier() {
        expectThrows(
            ParsingException.class,
            containsString("Invalid modifier [bogus] in HIGHLIGHT, expected [prefix]"),
            () -> query("FROM foo | HIGHLIGHT bogus = \"h_\" \"elasticsearch\" ON title")
        );
    }

    public void testHighlightWithOptions() {
        LogicalPlan plan = query(
            "FROM foo | HIGHLIGHT \"elasticsearch\" ON title WITH { \"fragment_size\": 150, \"number_of_fragments\": 2 }"
        );
        Highlight highlight = as(plan, Highlight.class);
        assertThat(highlight.options(), notNullValue());
        assertThat(highlight.options().keyFoldedMap().keySet(), equalTo(Set.of("fragment_size", "number_of_fragments")));
    }

    public void testHighlightAcceptsAllOptions() {
        LogicalPlan plan = query("""
            FROM foo | HIGHLIGHT "elasticsearch" ON title WITH {
              "pre_tags": ["<b>"], "post_tags": ["</b>"], "encoder": "html",
              "number_of_fragments": 2, "fragment_size": 150, "no_match_size": 100,
              "boundary_scanner": "word", "boundary_scanner_locale": "en-US", "order": "score",
              "analyzer": "standard", "max_analyzed_offset": 500 }""");
        Highlight highlight = as(plan, Highlight.class);
        assertThat(highlight.options().keyFoldedMap().keySet(), equalTo(Set.copyOf(Highlight.validOptionNames())));
    }

    public void testHighlightRejectsUnknownOption() {
        expectThrows(
            ParsingException.class,
            containsString("Invalid option [bogus] in HIGHLIGHT"),
            () -> query("FROM foo | HIGHLIGHT \"elasticsearch\" ON title WITH { \"bogus\": 1 }")
        );
    }

    public void testHighlightRejectsMapOptionValue() {
        expectThrows(
            ParsingException.class,
            containsString("Invalid value for option [pre_tags] in HIGHLIGHT, expected a constant, found [{ \"tag\": \"<b>\" }]"),
            () -> query("FROM foo | HIGHLIGHT \"elasticsearch\" ON title WITH { \"pre_tags\": { \"tag\": \"<b>\" } }")
        );
    }

    public void testHighlightAcceptsFunctionQuery() {
        LogicalPlan plan = query("FROM foo | HIGHLIGHT MATCH(title, \"x\") ON title");
        Highlight highlight = as(plan, Highlight.class);
        UnresolvedFunction match = as(highlight.query(), UnresolvedFunction.class);
        assertThat(match.name(), equalTo("MATCH"));
        assertThat(highlight.fields().size(), equalTo(1));
        assertThat(((UnresolvedAttribute) highlight.fields().get(0)).name(), equalTo("title"));
    }

    public void testHighlightTerminatesInsideFork() {
        LogicalPlan plan = query("""
            FROM foo
            | FORK ( HIGHLIGHT MATCH(title, "x") ON title )
                   ( WHERE a > 1 )
            """);
        Fork fork = as(plan, Fork.class);
        assertThat(fork.children().size(), equalTo(2));
        Eval firstBranch = as(fork.children().get(0), Eval.class);
        Highlight highlight = as(firstBranch.child(), Highlight.class);
        assertThat(as(highlight.query(), UnresolvedFunction.class).name(), equalTo("MATCH"));
    }

    public void testBasicSortCommand() {
        LogicalPlan plan = query("from text | where true | sort a+b asc nulls first, x desc nulls last | sort y asc | sort z desc");
        assertThat(plan, instanceOf(OrderBy.class));
        OrderBy orderBy = (OrderBy) plan;
        assertThat(orderBy.order().size(), equalTo(1));
        Order order = orderBy.order().get(0);
        assertThat(order.direction(), equalTo(Order.OrderDirection.DESC));
        assertThat(order.nullsPosition(), equalTo(Order.NullsPosition.FIRST));
        assertThat(order.child(), instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) order.child()).name(), equalTo("z"));

        assertThat(orderBy.children().size(), equalTo(1));
        assertThat(orderBy.children().get(0), instanceOf(OrderBy.class));
        orderBy = (OrderBy) orderBy.children().get(0);
        assertThat(orderBy.order().size(), equalTo(1));
        order = orderBy.order().get(0);
        assertThat(order.direction(), equalTo(Order.OrderDirection.ASC));
        assertThat(order.nullsPosition(), equalTo(Order.NullsPosition.LAST));
        assertThat(order.child(), instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) order.child()).name(), equalTo("y"));

        assertThat(orderBy.children().size(), equalTo(1));
        assertThat(orderBy.children().get(0), instanceOf(OrderBy.class));
        orderBy = (OrderBy) orderBy.children().get(0);
        assertThat(orderBy.order().size(), equalTo(2));
        order = orderBy.order().get(0);
        assertThat(order.direction(), equalTo(Order.OrderDirection.ASC));
        assertThat(order.nullsPosition(), equalTo(Order.NullsPosition.FIRST));
        assertThat(order.child(), instanceOf(Add.class));
        Add add = (Add) order.child();
        assertThat(add.left(), instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) add.left()).name(), equalTo("a"));
        assertThat(add.right(), instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) add.right()).name(), equalTo("b"));
        order = orderBy.order().get(1);
        assertThat(order.direction(), equalTo(Order.OrderDirection.DESC));
        assertThat(order.nullsPosition(), equalTo(Order.NullsPosition.LAST));
        assertThat(order.child(), instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) order.child()).name(), equalTo("x"));

        assertThat(orderBy.children().size(), equalTo(1));
        assertThat(orderBy.children().get(0), instanceOf(Filter.class));
        assertThat(orderBy.children().get(0).children().size(), equalTo(1));
        assertThat(orderBy.children().get(0).children().get(0), instanceOf(UnresolvedRelation.class));
    }

    public void testSubquery() {
        assumeTrue("Requires EXPLAIN capability", EsqlCapabilities.Cap.EXPLAIN.isEnabled());
        assertEqualsIgnoringIds(new Explain(EMPTY, PROCESSING_CMD_INPUT), query("explain ( row a = 1 )"));
    }

    private static final int DEFAULT_MAX_COMMAND_COUNT = EsqlFlags.ESQL_MAX_COMMAND_COUNT.getDefault(Settings.EMPTY);

    public void testDeepSubqueryFailsMaxCommandCount() {
        String pipes = " | where a > 0".repeat(DEFAULT_MAX_COMMAND_COUNT);
        query("from foo, (from bar" + pipes + ")");
        expectThrows(
            ParsingException.class,
            containsString("ES|QL statement exceeded the maximum of [500] commands allowed, including the commands in its subqueries"),
            () -> query("from foo, (from bar" + pipes + " | where a > 0)")
        );
    }

    public void testMaxCommandCountIsSharedAcrossSubqueries() {
        String pipes = " | where a > 0".repeat(DEFAULT_MAX_COMMAND_COUNT / 2);
        query("from foo, (from bar" + pipes + "), (from baz" + pipes + ")");
        query("from foo, (from bar" + pipes + ")" + pipes);
        expectThrows(
            ParsingException.class,
            containsString("ES|QL statement exceeded the maximum of [500] commands allowed, including the commands in its subqueries"),
            () -> query("from foo, (from bar" + pipes + "), (from baz" + pipes + "), (from qux | where a > 0)")
        );
        expectThrows(
            ParsingException.class,
            containsString("ES|QL statement exceeded the maximum of [500] commands allowed, including the commands in its subqueries"),
            () -> query("from foo, (from bar" + pipes + ")" + pipes + " | where a > 0")
        );
    }

    private static QueryPragmas pragma(Setting<Integer> pragma, int value) {
        return new QueryPragmas(Settings.builder().put(pragma.getKey(), value).build());
    }

    public void testMaxCommandCountIsConfigurable() {
        String query = "from foo, (from bar" + " | where a > 0".repeat(3) + ")" + " | where a > 0".repeat(2);
        TEST_PARSER.parse(
            query,
            new QueryParams(),
            new InferenceSettings(Settings.EMPTY),
            pragma(QueryPragmas.MAX_COMMAND_COUNT, 5),
            EsqlFlags.DEFAULTS
        );
        expectThrows(
            ParsingException.class,
            containsString("ES|QL statement exceeded the maximum of [4] commands allowed, including the commands in its subqueries"),
            () -> TEST_PARSER.parse(
                query,
                new QueryParams(),
                new InferenceSettings(Settings.EMPTY),
                pragma(QueryPragmas.MAX_COMMAND_COUNT, 4),
                EsqlFlags.DEFAULTS
            )
        );
    }

    private static void parseWithParserLimits(String query, int maxBinaryOperatorsPerExpression, int maxParenthesesCount) {
        TEST_PARSER.parse(
            query,
            new QueryParams(),
            new InferenceSettings(Settings.EMPTY),
            QueryPragmas.EMPTY,
            EsqlFlags.withParserLimits(maxBinaryOperatorsPerExpression, maxParenthesesCount)
        );
    }

    private static void expectParserLimitError(String query, int maxBinaryOperatorsPerExpression, int maxParenthesesCount, String message) {
        expectThrows(
            ParsingException.class,
            containsString(message),
            () -> parseWithParserLimits(query, maxBinaryOperatorsPerExpression, maxParenthesesCount)
        );
    }

    public void testMaxBinaryOperatorsIsConfigurable() {
        String query = "row x = 1 + 1 + 1";
        parseWithParserLimits(query, 2, MAX_PARENTHESES_COUNT);
        // the message reports the configured limit, not the default, and the setting to change it
        expectParserLimitError(
            query,
            1,
            MAX_PARENTHESES_COUNT,
            "ES|QL statement exceeded the maximum number of binary operators allowed between commas or pipes (1), "
                + "set by the [esql.query.max_binary_operators_per_expression] cluster setting"
        );
    }

    public void testMaxParenthesesCountIsConfigurable() {
        String query = "row x = abs(abs(1))";
        // the parser allows half of the count of opening and closing parentheses, rounded down: 4 -> 2, 5 -> 2, 3 -> 1
        parseWithParserLimits(query, MAX_BINARY_OPERATORS, 4);
        parseWithParserLimits(query, MAX_BINARY_OPERATORS, 5);
        expectParserLimitError(
            query,
            MAX_BINARY_OPERATORS,
            3,
            "ES|QL statement exceeded the maximum number of left parentheses allowed in an expression (1), "
                + "which is half of the [esql.query.max_parentheses_count] cluster setting"
        );
        expectParserLimitError(query, MAX_BINARY_OPERATORS, 2, "maximum number of left parentheses allowed in an expression (1)");
    }

    public void testConfiguredLimitsAreResetBySeparators() {
        // each segment between the commas and the pipes has at most 3 operators and 2 left parentheses
        parseWithParserLimits("from test | eval a = 1 + 1 + 1, b = abs(abs(1)) | where abs(abs(x)) > 0 and x > 0", 3, 4);
        // without a separator the same operators and parentheses are over the limit
        expectParserLimitError(
            "from test | eval a = 1 + 1 + 1 + 1 + 1",
            3,
            MAX_PARENTHESES_COUNT,
            "maximum number of binary operators allowed between commas or pipes (3)"
        );
        expectParserLimitError(
            "from test | eval a = abs(abs(abs(1)))",
            MAX_BINARY_OPERATORS,
            4,
            "maximum number of left parentheses allowed in an expression (2)"
        );
    }

    private static final String MAX_BINARY_OPERATORS_ERROR =
        "ES|QL statement exceeded the maximum number of binary operators allowed between commas or pipes (" + MAX_BINARY_OPERATORS + ")";

    private static final String MAX_LEFT_PARENTHESES_ERROR =
        "ES|QL statement exceeded the maximum number of left parentheses allowed in an expression (" + MAX_LEFT_PARENTHESES + ")";

    private static final String MAX_EXPRESSION_DEPTH_ERROR = "ES|QL statement exceeded the maximum expression depth allowed ("
        + ExpressionBuilder.MAX_EXPRESSION_DEPTH
        + ")";

    /** A balanced binary tree of {@code leaf + leaf}, such as {@code ((a + a) + (a + a))}, with 2^levels leaves. */
    private static String balancedAdditionTree(String leaf, int levels) {
        String expr = leaf;
        for (int i = 0; i < levels; i++) {
            expr = "(" + expr + " + " + expr + ")";
        }
        return expr;
    }

    private static String balancedAdditionTree(int levels) {
        return balancedAdditionTree("a", levels);
    }

    /** A balanced binary tree of nested function calls without any operator, such as {@code max(max(0,0),max(0,0))}. */
    private static String balancedFunctionCallTree(int levels) {
        String expr = "0";
        for (int i = 0; i < levels; i++) {
            expr = "max(" + expr + "," + expr + ")";
        }
        return expr;
    }

    /** {@code ROW x0 = 1 + 1, x1 = 1 + 1, ...} with one binary operator per field. */
    private static String fieldsWithOneOperatorEach(String prefix, int fields) {
        return IntStream.range(0, fields).mapToObj(i -> prefix + i + " = 1 + 1").collect(Collectors.joining(", "));
    }

    /** {@code abs(1), abs(1), ...} with one left parenthesis per item. */
    private static String functionCalls(int count) {
        return IntStream.range(0, count).mapToObj(i -> "abs(1)").collect(Collectors.joining(", "));
    }

    public void testFlatOperatorChainFailsMaxBinaryOperators() {
        expectError("row x = 0" + " + 0".repeat(MAX_BINARY_OPERATORS + 1), MAX_BINARY_OPERATORS_ERROR);
        expectError("from test | eval y = a" + " - a".repeat(MAX_BINARY_OPERATORS + 1), MAX_BINARY_OPERATORS_ERROR);
        expectError("from test | where a > 0" + " and a > 0".repeat(MAX_BINARY_OPERATORS), MAX_BINARY_OPERATORS_ERROR);
        expectError("from test | eval y = a" + "::long".repeat(MAX_BINARY_OPERATORS + 1), MAX_BINARY_OPERATORS_ERROR);
    }

    /** The levels of the largest balanced tree that {@link #SMALL_PARENTHESES_COUNT} accepts: 2^3 - 1 = 7 left parentheses. */
    private static final int SMALL_TREE_LEVELS = 3;

    /** A lowered {@link EsqlFlags#ESQL_MAX_PARENTHESES_COUNT}, which allows 8 left parentheses. */
    private static final int SMALL_PARENTHESES_COUNT = 16;

    private static final String SMALL_LEFT_PARENTHESES_ERROR = "exceeded the maximum number of left parentheses allowed in an expression ("
        + SMALL_PARENTHESES_COUNT / 2
        + ")";

    public void testBalancedOperatorTreeFailsMaxLeftParentheses() {
        // Reproduces https://github.com/elastic/esql-planning/issues/2297: shallow parenthesis nesting, but a huge number of operators
        expectError("from test | eval y = " + balancedAdditionTree(17) + " | keep y", MAX_LEFT_PARENTHESES_ERROR);
        // 2^10 - 1 = 1023 parentheses
        expectError("from test | eval y = " + balancedAdditionTree(10), MAX_LEFT_PARENTHESES_ERROR);
        // A small tree under a lowered limit covers the same boundary as a tree just below the default limit. Parsing a tree of 255
        // parentheses, as the default limit would allow, makes ANTLR allocate about 1 GB and keep hundreds of MB alive, which is
        // too much for the heap of the test JVM
        parseWithParserLimits(
            "from test | eval y = " + balancedAdditionTree(SMALL_TREE_LEVELS) + " | keep y",
            MAX_BINARY_OPERATORS,
            SMALL_PARENTHESES_COUNT
        );
        expectParserLimitError(
            "from test | eval y = " + balancedAdditionTree(SMALL_TREE_LEVELS + 1) + " | keep y",
            MAX_BINARY_OPERATORS,
            SMALL_PARENTHESES_COUNT,
            SMALL_LEFT_PARENTHESES_ERROR
        );
    }

    public void testBalancedFunctionCallTreeFailsMaxLeftParentheses() {
        // No binary operators at all, but the cost of parsing grows with the nested calls: 2^10 - 1 = 1023 calls take gigabytes of heap
        expectError("row x = " + balancedFunctionCallTree(10), MAX_LEFT_PARENTHESES_ERROR);
        expectError("row x = " + balancedFunctionCallTree(15), MAX_LEFT_PARENTHESES_ERROR);
        // 2^5 - 1 = 31 calls
        query("row x = " + balancedFunctionCallTree(5));
    }

    public void testCommasInsideParenthesesDoNotHideLeftParentheses() {
        // The commas of the inner function calls reset the operator count, but not the count of the left parentheses
        expectError("from test | eval y = " + balancedAdditionTree("coalesce(a, a)", 10) + " | keep y", MAX_LEFT_PARENTHESES_ERROR);
        expectError("from test | eval y = abs(" + balancedAdditionTree("coalesce(a, a)", 9) + ", 1)", MAX_LEFT_PARENTHESES_ERROR);
    }

    public void testLeftParenthesesUpToMaxAreAccepted() {
        query("row x = coalesce(" + functionCalls(MAX_LEFT_PARENTHESES - 1) + ")");
        expectError("row x = coalesce(" + functionCalls(MAX_LEFT_PARENTHESES) + ")", MAX_LEFT_PARENTHESES_ERROR);
    }

    public void testLeftParenthesesAreResetByTopLevelCommaAndPipe() {
        // Fields of a command are independent
        query("row " + IntStream.range(0, 5 * MAX_LEFT_PARENTHESES).mapToObj(i -> "x" + i + " = abs(1)").collect(Collectors.joining(", ")));
        // Commands are independent
        String calls = functionCalls(MAX_LEFT_PARENTHESES - 1);
        query("from test | eval a = coalesce(" + calls + ") | eval b = coalesce(" + calls + ") | keep a, b");
        // A pipe or a comma inside parentheses do not reset the count of the enclosing expression
        expectError("from test | eval a = coalesce(" + calls + ", " + calls + ")", MAX_LEFT_PARENTHESES_ERROR);
        expectError("from test | where x in (from a | where " + calls + " | where " + calls + ")", MAX_LEFT_PARENTHESES_ERROR);
    }

    public void testBinaryOperatorCountIsResetByComma() {
        // Fields of a command are independent expressions, so any number of them is fine
        query("row " + fieldsWithOneOperatorEach("x", 5 * MAX_BINARY_OPERATORS));
        query("from test | eval " + fieldsWithOneOperatorEach("x", 5 * MAX_BINARY_OPERATORS) + " | keep x0");
        // Arguments of a function call are independent expressions too
        query("row x = coalesce(" + IntStream.range(0, 2300).mapToObj(i -> "1 + 1").collect(Collectors.joining(", ")) + ")");
        // COUNT(*) is conservatively counted as a multiplication
        query(
            "from test | stats "
                + IntStream.range(0, 5 * MAX_BINARY_OPERATORS).mapToObj(i -> "c" + i + " = count(*)").collect(Collectors.joining(", "))
        );
        // Two trees in two fields are accepted, the same trees in one expression are not. The limit is lowered so that the trees stay
        // small, see testBalancedOperatorTreeFailsMaxLeftParentheses
        String tree = balancedAdditionTree(SMALL_TREE_LEVELS);
        parseWithParserLimits("from test | eval x = " + tree + ", y = " + tree, MAX_BINARY_OPERATORS, SMALL_PARENTHESES_COUNT);
        expectParserLimitError(
            "from test | eval x = " + tree + " + " + tree,
            MAX_BINARY_OPERATORS,
            SMALL_PARENTHESES_COUNT,
            SMALL_LEFT_PARENTHESES_ERROR
        );
    }

    public void testBinaryOperatorCountIsResetByPipe() {
        // The limit of the left parentheses is lowered so that the trees stay small, see testBalancedOperatorTreeFailsMaxLeftParentheses
        String tree = balancedAdditionTree(SMALL_TREE_LEVELS);
        // Each command is below the limit while the statement total is above it
        parseWithParserLimits(
            "from test | eval x = " + tree + " | eval y = " + tree + " | eval z = " + tree + " | keep x",
            MAX_BINARY_OPERATORS,
            SMALL_PARENTHESES_COUNT
        );
        String conditions = " and a > 0".repeat(MAX_BINARY_OPERATORS / 4);
        query("from test | where a > 0" + conditions + " | where a > 0" + conditions + " | where a > 0" + conditions);
    }

    public void testNestedPipeDoesNotResetBinaryOperatorCount() {
        // Each half is below the limit, the subquery between them must not hide the operators of the enclosing WHERE
        String conditions = " and a > 0".repeat(MAX_BINARY_OPERATORS * 2 / 5);
        expectError("from test | where a > 0" + conditions + " and x in (from sub | keep x)" + conditions, MAX_BINARY_OPERATORS_ERROR);
    }

    public void testOperatorsWithoutSeparatorFailMaxBinaryOperators() {
        // The function call does not hide the operators from the check, because they are not separated by a comma
        expectError("from test | eval x = abs(a" + " + a".repeat(MAX_BINARY_OPERATORS + 1) + ")", MAX_BINARY_OPERATORS_ERROR);
        expectError(
            "from test | where abs(a" + " + a".repeat(MAX_BINARY_OPERATORS / 2) + ") > 0" + " and a > 0".repeat(MAX_BINARY_OPERATORS / 2),
            MAX_BINARY_OPERATORS_ERROR
        );
    }

    public void testLimitsAreCheckedWhenTheLexerFails() {
        // The parser would work on everything before the invalid character, so the limits must hold for that part
        List<String> invalidEnds = List.of(" | keep \u00c5", " \"unterminated", " /* unterminated");
        for (String end : invalidEnds) {
            expectError("row x = 0" + " + 0".repeat(MAX_BINARY_OPERATORS + 1) + end, MAX_BINARY_OPERATORS_ERROR);
            // 2^11 - 1 = 2047 parentheses, well over the limit while the lexed tokens stay small
            expectError("from test | eval y = " + balancedAdditionTree(11) + end, MAX_LEFT_PARENTHESES_ERROR);
            expectError("row x = " + balancedFunctionCallTree(10) + end, MAX_LEFT_PARENTHESES_ERROR);
            expectError(
                "row x = "
                    + "(".repeat(ExpressionBuilder.MAX_EXPRESSION_DEPTH + 1)
                    + "1"
                    + ")".repeat(ExpressionBuilder.MAX_EXPRESSION_DEPTH + 1)
                    + end,
                MAX_EXPRESSION_DEPTH_ERROR
            );
        }
    }

    public void testLexerErrorIsReportedWhenTheLimitsHold() {
        // The query is parsed lazily again, so the first error in the query is reported, not necessarily the lexer error
        expectError("from test | keep \u00c5", "token recognition error at: '\u00c5'");
        expectError("from test | eval y = " + balancedAdditionTree(3) + " | keep \u00c5", "token recognition error at: '\u00c5'");
        expectError("from | keep \u00c5", "mismatched input '|' expecting");
    }

    public void testUnmatchedRightParenthesisIsReportedByTheParser() {
        for (String query : List.of("row x = ) | eval y = 1", "row x = 1) + (2", ") | eval " + fieldsWithOneOperatorEach("x", 10))) {
            ParsingException e = expectThrows(ParsingException.class, () -> query(query));
            assertThat(e.getMessage(), not(containsString("exceeded the maximum")));
        }
    }

    public void testOperatorLikeTokensInStringsAndCommentsAreNotCounted() {
        String plusses = "+".repeat(MAX_BINARY_OPERATORS + 1);
        query("row x = \"" + plusses + "\"");
        query("row x = 1 // " + plusses);
        query("row x = 1 /* " + plusses + " */");
    }

    public void testBlockComments() {
        assumeTrue("Requires EXPLAIN capability", EsqlCapabilities.Cap.EXPLAIN.isEnabled());
        String query = " explain ( from foo )";
        LogicalPlan expected = query(query);

        int wsIndex = query.indexOf(' ');

        do {
            String queryWithComment = query.substring(0, wsIndex) + "/*explain ( \nfrom bar ) */" + query.substring(wsIndex + 1);

            assertEqualsIgnoringIds(expected, query(queryWithComment));

            wsIndex = query.indexOf(' ', wsIndex + 1);
        } while (wsIndex >= 0);
    }

    public void testSingleLineComments() {
        assumeTrue("Requires EXPLAIN capability", EsqlCapabilities.Cap.EXPLAIN.isEnabled());
        String query = " explain ( from foo ) ";
        LogicalPlan expected = query(query);

        int wsIndex = query.indexOf(' ');

        do {
            String queryWithComment = query.substring(0, wsIndex) + "//explain ( from bar ) \n" + query.substring(wsIndex + 1);

            assertEqualsIgnoringIds(expected, query(queryWithComment));

            wsIndex = query.indexOf(' ', wsIndex + 1);
        } while (wsIndex >= 0);
    }

    public void testNewLines() {
        String[] delims = new String[] { "", "\r", "\n", "\r\n" };
        Function<String, String> queryFun = d -> d + "from " + d + " foo " + d + "| eval " + d + " x = concat(bar, \"baz\")" + d;
        LogicalPlan reference = query(queryFun.apply(delims[0]));
        for (int i = 1; i < delims.length; i++) {
            LogicalPlan candidate = query(queryFun.apply(delims[i]));
            assertThat(candidate, equalToIgnoringIds(reference));
        }
    }

    public void testSuggestAvailableSourceCommandsOnParsingError() {
        var cases = new ArrayList<Tuple<String, String>>();
        cases.add(Tuple.tuple("frm foo", "frm"));
        cases.add(Tuple.tuple("expln[from bar]", "expln"));
        cases.add(Tuple.tuple("not-a-thing logs", "not-a-thing"));
        cases.add(Tuple.tuple("high5 a", "high5"));
        cases.add(Tuple.tuple("a+b = c", "a+b"));
        cases.add(Tuple.tuple("a//hi", "a"));
        cases.add(Tuple.tuple("a/*hi*/", "a"));
        if (EsqlCapabilities.Cap.EXPLAIN.isEnabled()) {
            cases.add(Tuple.tuple("explain ( frm a )", "frm"));
        }

        for (Tuple<String, String> queryWithUnexpectedCmd : cases) {
            expectThrows(
                ParsingException.class,
                allOf(
                    containsString("mismatched input '" + queryWithUnexpectedCmd.v2() + "'"),
                    containsString("'from'"),
                    containsString("'row'")
                ),
                () -> query(queryWithUnexpectedCmd.v1())
            );

        }
    }

    public void testSuggestAvailableProcessingCommandsOnParsingError() {
        for (Tuple<String, String> queryWithUnexpectedCmd : List.of(
            Tuple.tuple("from a | filter b > 1", "filter"),
            Tuple.tuple("from a | explain ( row 1 )", "explain"),
            Tuple.tuple("from a | not-a-thing", "not-a-thing"),
            Tuple.tuple("from a | high5 a", "high5"),
            Tuple.tuple("from a | a+b = c", "a+b"),
            Tuple.tuple("from a | a//hi", "a"),
            Tuple.tuple("from a | a/*hi*/", "a")
        )) {
            expectThrows(
                ParsingException.class,
                allOf(
                    containsString("mismatched input '" + queryWithUnexpectedCmd.v2() + "'"),
                    containsString("'eval'"),
                    containsString("'limit'"),
                    containsString("'where'")
                ),
                () -> query(queryWithUnexpectedCmd.v1())
            );
        }
    }

    public void testDeprecatedIsNullFunction() {
        expectError(
            "from test | eval x = is_null(f)",
            "line 1:22: is_null function is not supported anymore, please use 'is null'/'is not null' predicates instead"
        );
        expectError(
            "row x = is_null(f)",
            "line 1:9: is_null function is not supported anymore, please use 'is null'/'is not null' predicates instead"
        );

        if (Build.current().isSnapshot()) {
            expectError(
                "from test | eval x = ?fn1(f)",
                List.of(paramAsIdentifier("fn1", "IS_NULL")),
                "line 1:22: is_null function is not supported anymore, please use 'is null'/'is not null' predicates instead"
            );
        }
        if (EsqlCapabilities.Cap.DOUBLE_PARAMETER_MARKERS_FOR_IDENTIFIERS.isEnabled()) {
            expectError(
                "from test | eval x = ??fn1(f)",
                List.of(paramAsConstant("fn1", "IS_NULL")),
                "line 1:22: is_null function is not supported anymore, please use 'is null'/'is not null' predicates instead"
            );
        }
    }

    public void testMetadataFieldOnOtherSources() {
        expectError("row a = 1 metadata _index", "line 1:20: extraneous input '_index' expecting <EOF>");
        expectError("show info metadata _index", "line 1:11: token recognition error at: 'm'");
        if (EsqlCapabilities.Cap.EXPLAIN.isEnabled()) {
            expectError("explain ( from foo ) metadata _index", "line 1:22: token recognition error at: 'm'");
        }
    }

    /**
     * The parser leaves every {@code METADATA} name unresolved, a known one, an unknown one and a pattern alike, in the order written.
     */
    public void testMetadataNamesParseUnresolved() {
        List<UnresolvedRelation> relations = query("FROM x METADATA _index, _bogus, _ind*").collect(UnresolvedRelation.class);
        assertThat(relations, hasSize(1));
        List<String> patterns = new ArrayList<>();
        for (NamedExpression field : relations.get(0).metadataFields()) {
            patterns.add(as(field, UnresolvedMetadataAttributeExpression.class).pattern());
        }
        assertThat(patterns, contains("_index", "_bogus", "_ind*"));
    }

    /**
     * The parsed plan prints with its {@code METADATA} names unresolved, as {@code EXPLAIN} and the anonymized failure log print it.
     */
    public void testParsedPlanWithMetadataPrints() {
        LogicalPlan plan = query("FROM x METADATA _index, _bogus, _ind*");
        assertThat(plan.toString(), containsString("_index,_bogus,_ind*"));
        String json = PlanJsonLog.toJsonOrNull(plan);
        assertThat(json, notNullValue());
        assertThat(json, containsString("_bogus"));
    }

    public void testMetadataFieldMultipleDeclarations() {
        expectError("from test metadata _index, _version, _index", "1:38: metadata field [_index] already declared [@1:20]");
    }

    /**
     * An info command keeps the source's {@code METADATA} names and appends {@code _doc} to them.
     */
    public void testInfoCommandsKeepMetadataAndAddDoc() {
        for (String command : List.of("TS_INFO", "METRICS_INFO")) {
            List<UnresolvedRelation> relations = query("TS k8s METADATA _index | " + command).collect(UnresolvedRelation.class);
            assertThat(command, relations, hasSize(1));
            assertThat(
                command,
                relations.get(0).metadataFields().stream().map(MetadataAttribute::metadataName).toList(),
                contains("_index", "_doc")
            );
        }
    }

    /**
     * An info command reads the source's {@code METADATA} names without resolving them: a pattern is kept and {@code _doc} appended,
     * and a {@code _doc} the user wrote is kept as written, with nothing injected next to it.
     */
    public void testInfoCommandsReadUnresolvedMetadataNames() {
        for (String command : List.of("TS_INFO", "METRICS_INFO")) {
            UnresolvedRelation pattern = query("TS k8s METADATA _ind* | " + command).collect(UnresolvedRelation.class).get(0);
            assertThat(command, pattern.metadataFields().stream().map(MetadataAttribute::metadataName).toList(), contains("_ind*", "_doc"));

            UnresolvedRelation doc = query("TS k8s METADATA _doc | " + command).collect(UnresolvedRelation.class).get(0);
            assertThat(command, doc.metadataFields(), hasSize(1));
            UnresolvedMetadataAttributeExpression written = as(doc.metadataFields().get(0), UnresolvedMetadataAttributeExpression.class);
            assertThat(command, written.pattern(), equalTo("_doc"));
        }
    }

    public void testDissectPattern() {
        LogicalPlan cmd = processingCommand("dissect a \"%{foo}\"");
        assertEquals(Dissect.class, cmd.getClass());
        Dissect dissect = (Dissect) cmd;
        assertEquals("%{foo}", dissect.parser().pattern());
        assertEquals("", dissect.parser().appendSeparator());
        assertEqualsIgnoringIds(List.of(referenceAttribute("foo", KEYWORD)), dissect.extractedFields());

        for (String separatorName : List.of("append_separator", "APPEND_SEPARATOR", "AppEnd_SeparAtor")) {
            cmd = processingCommand("dissect a \"%{foo}\" " + separatorName + "=\",\"");
            assertEquals(Dissect.class, cmd.getClass());
            dissect = (Dissect) cmd;
            assertEquals("%{foo}", dissect.parser().pattern());
            assertEquals(",", dissect.parser().appendSeparator());
            assertEqualsIgnoringIds(List.of(referenceAttribute("foo", KEYWORD)), dissect.extractedFields());
        }

        for (Tuple<String, String> queryWithUnexpectedCmd : List.of(
            Tuple.tuple("from a | dissect foo \"\"", "[]"),
            Tuple.tuple("from a | dissect foo \" \"", "[ ]"),
            Tuple.tuple("from a | dissect foo \"no fields\"", "[no fields]")
        )) {
            expectError(queryWithUnexpectedCmd.v1(), "Invalid pattern for dissect: " + queryWithUnexpectedCmd.v2());
        }

        expectError("from a | dissect foo \"%{*a}:%{&a}\"", "Reference keys not supported in dissect patterns: [%{*a}]");
        expectError("from a | dissect foo \"%{bar}\" invalid_option=3", "Invalid option for dissect: [invalid_option]");
        expectError(
            "from a | dissect foo \"%{bar}\" append_separator=3",
            "Invalid value for dissect append_separator: expected a string, but was [3]"
        );
        expectError("from a | dissect foo \"%{}\"", "Invalid pattern for dissect: [%{}]");
    }

    public void testGrokPattern() {
        LogicalPlan cmd = processingCommand("grok a \"%{WORD:foo}\"");
        assertEquals(Grok.class, cmd.getClass());
        Grok grok = (Grok) cmd;
        assertEquals("%{WORD:foo}", grok.parser().pattern());
        assertEqualsIgnoringIds(List.of(referenceAttribute("foo", KEYWORD)), grok.extractedFields());

        expectThrows(
            ParsingException.class,
            containsString("Invalid pattern [%{_invalid_:x}] for grok: Unable to find pattern [_invalid_] in Grok's pattern dictionary"),
            () -> query("row a = \"foo bar\" | grok a \"%{_invalid_:x}\"")
        );

        cmd = processingCommand("grok a \"%{WORD:foo} %{WORD:foo}\"");
        assertEquals(Grok.class, cmd.getClass());
        grok = (Grok) cmd;
        assertEquals("%{WORD:foo} %{WORD:foo}", grok.parser().pattern());
        assertEqualsIgnoringIds(List.of(referenceAttribute("foo", KEYWORD)), grok.extractedFields());

        expectError(
            "row a = \"foo bar\" | GROK a \"%{NUMBER:foo} %{WORD:foo}\"",
            "line 1:21: Invalid GROK pattern [%{NUMBER:foo} %{WORD:foo}]:"
                + " the attribute [foo] is defined multiple times with different types"
        );

        expectError(
            "row a = \"foo\" | GROK a \"(?P<justification>.+)\"",
            "line 1:24: Invalid GROK pattern [(?P<justification>.+)]: [undefined group option]"
        );

        expectError(
            "row a = \"foo bar\" | GROK a \"%{NUMBER:foo}\", \"%{WORD:foo}\"",
            "line 1:21: Invalid GROK patterns [%{NUMBER:foo}, %{WORD:foo}]:"
                + " the attribute [foo] is defined multiple times with different types"
        );

        expectError(
            "row a = \"foo\" | GROK a \"%{WORD:foo}\", \"(?P<justification>.+)\"",
            "line 1:39: Invalid GROK pattern [(?P<justification>.+)]: [undefined group option]"
        );

        // when combining the pattern, the resulting string could be valid, but the single patterns are invalid
        expectError("""
            ROW a = "foo bar"
            | GROK a "(%{WORD:word}", "x)"
            """, "line 2:10: Invalid GROK pattern [(%{WORD:word}]: [end pattern with unmatched parenthesis]");
    }

    public void testLikeRLike() {
        LogicalPlan cmd = processingCommand("where foo like \"*bar*\"");
        assertEquals(Filter.class, cmd.getClass());
        Filter filter = (Filter) cmd;
        assertEquals(WildcardLike.class, filter.condition().getClass());
        WildcardLike like = (WildcardLike) filter.condition();
        assertEquals("*bar*", like.pattern().pattern());

        cmd = processingCommand("where foo rlike \".*bar.*\"");
        assertEquals(Filter.class, cmd.getClass());
        filter = (Filter) cmd;
        assertEquals(RLike.class, filter.condition().getClass());
        RLike rlike = (RLike) filter.condition();
        assertEquals(".*bar.*", rlike.pattern().asJavaRegex());

        expectError(
            "from a | where foo like \"(?i)(^|[^a-zA-Z0-9_-])nmap($|\\\\.)\"",
            "line 1:16: Invalid pattern for LIKE [(?i)(^|[^a-zA-Z0-9_-])nmap($|\\.)]: "
                + "[Invalid sequence - escape character is not followed by special wildcard char]"
        );
    }

    public void testLikeRLikeConstantExpression() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        // At parse time, a non-literal RHS produces an DeferredRegexExpression placeholder.
        // The optimizer folds the pattern and ReplaceDeferredRegex converts it to WildcardLike/RLike.
        LogicalPlan cmd = processingCommand("where foo like concat(\"pre\", \"fix*\")");
        assertEquals(Filter.class, cmd.getClass());
        assertEquals(DeferredRegexExpression.class, ((Filter) cmd).condition().getClass());
        assertEquals(DeferredRegexExpression.Variant.LIKE, ((DeferredRegexExpression) ((Filter) cmd).condition()).variant());

        cmd = processingCommand("where foo rlike concat(\"pre\", \".*\")");
        assertEquals(Filter.class, cmd.getClass());
        assertEquals(DeferredRegexExpression.class, ((Filter) cmd).condition().getClass());
        assertEquals(DeferredRegexExpression.Variant.RLIKE, ((DeferredRegexExpression) ((Filter) cmd).condition()).variant());

        // Integer literals parse as DeferredRegexExpression too, but the query still fails:
        // post-optimization verification rejects non-string patterns (see OptimizerVerificationTests).
        cmd = processingCommand("where foo like 12");
        assertEquals(Filter.class, cmd.getClass());
        assertEquals(DeferredRegexExpression.class, ((Filter) cmd).condition().getClass());
        assertEquals(DeferredRegexExpression.Variant.LIKE, ((DeferredRegexExpression) ((Filter) cmd).condition()).variant());

        cmd = processingCommand("where foo rlike 12");
        assertEquals(Filter.class, cmd.getClass());
        assertEquals(DeferredRegexExpression.class, ((Filter) cmd).condition().getClass());
        assertEquals(DeferredRegexExpression.Variant.RLIKE, ((DeferredRegexExpression) ((Filter) cmd).condition()).variant());
    }

    public void testLikeRLikeConstantExpressionComposition() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        // The single-value LIKE/RLIKE grammar rule now takes a primaryExpression, which composes with the
        // surrounding boolean operators exactly like the old stringOrParameter form.
        Filter and = (Filter) processingCommand("where foo like concat(\"a\", \"*\") and bar > 2");
        And andCond = as(and.condition(), And.class);
        assertEquals(DeferredRegexExpression.class, andCond.left().getClass());
        assertEquals(GreaterThan.class, andCond.right().getClass());

        // A literal RHS still takes the parse-time fast path (WildcardLike), while a constant expression
        // on the other side of the OR becomes an DeferredRegexExpression placeholder.
        Filter or = (Filter) processingCommand("where foo like \"a*\" or bar rlike concat(\"b\", \".*\")");
        Or orCond = as(or.condition(), Or.class);
        assertEquals(WildcardLike.class, orCond.left().getClass());
        assertEquals(DeferredRegexExpression.class, orCond.right().getClass());

        Filter not = (Filter) processingCommand("where not (foo like concat(\"a\", \"*\"))");
        Not notCond = as(not.condition(), Not.class);
        assertEquals(DeferredRegexExpression.class, notCond.field().getClass());
    }

    public void testLikeRLikeConstantExpressionCast() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        // A cast expression (`::`) is a primaryExpression, so it is accepted and deferred to the optimizer as
        // an DeferredRegexExpression. Whether it ultimately succeeds depends on the folded value/type, which
        // is exercised in OptimizerVerificationTests.
        for (String pattern : new String[] { "\"abc\"::keyword", "12::keyword", "last_name::keyword" }) {
            Filter cmd = (Filter) processingCommand("where foo like " + pattern);
            assertEquals(DeferredRegexExpression.class, cmd.condition().getClass());
            assertEquals(DeferredRegexExpression.Variant.LIKE, ((DeferredRegexExpression) cmd.condition()).variant());
        }
    }

    public void testLikeRLikeConstantExpressionParentheses() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        // Behavior change: a single parenthesized string now binds to the single-value #likeExpression rule
        // (which precedes #likeListExpression), so it produces a WildcardLike rather than a one-element list.
        Filter single = (Filter) processingCommand("where foo like (\"a*\")");
        WildcardLike like = as(single.condition(), WildcardLike.class);
        assertEquals("a*", like.pattern().pattern());

        // Two-or-more elements still match the list rule.
        Filter list = (Filter) processingCommand("where foo like (\"a*\", \"b*\")");
        assertEquals(WildcardLikeList.class, list.condition().getClass());

        // A parenthesized non-literal expression is deferred to the optimizer.
        Filter paren = (Filter) processingCommand("where foo like (concat(\"a\", \"*\"))");
        assertEquals(DeferredRegexExpression.class, paren.condition().getClass());
    }

    public void testLikeRLikeConstantExpressionFieldReference() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        // A field reference on the RHS parses as an DeferredRegexExpression; it is rejected later as
        // non-foldable (see OptimizerVerificationTests).
        for (String pattern : new String[] { "last_name", "some.nested.field" }) {
            Filter cmd = (Filter) processingCommand("where foo like " + pattern);
            assertEquals(DeferredRegexExpression.class, cmd.condition().getClass());
        }
    }

    public void testLikeRLikeConstantExpressionParseErrors() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        // Binary operators are not part of primaryExpression, so they are not accepted on the RHS without parentheses.
        expectError("from a | where foo like \"a\" + \"b\"", "mismatched input '+' expecting {<EOF>, '|', 'and', '::', 'or'}");
        // Missing RHS.
        expectError("from a | where foo like", "no viable alternative at input 'foo like'");
        // A bare wildcard token is not a valid expression.
        expectError("from a | where foo like *", "no viable alternative at input 'foo like *'");
        // Array literals are not valid scalar patterns; the correct multi-pattern form is LIKE ("p1", "p2").
        // Without this check the list would silently fold to a garbled hex-string that matches nothing.
        expectError(
            "from a | where foo like [\"Geo*\", \"Ab*\"]",
            "Invalid pattern for LIKE [\"Geo*\",\"Ab*\"]: expected a scalar string, not a list"
        );
        expectError(
            "from a | where foo rlike [\"geo.*\", \"ab.*\"]",
            "Invalid pattern for RLIKE [\"geo.*\",\"ab.*\"]: expected a scalar string, not a list"
        );
    }

    public void testIdentifierPatternTooComplex() {
        // It is incredibly unlikely that we will see this limit hit in practice
        // The repetition value 2450 was a ballpark estimate and validated experimentally
        String explodingWildcard = "a*".repeat(2450);
        expectError("FROM a | KEEP " + explodingWildcard, "Pattern was too complex to determinize");
    }

    public void testEnrich() {
        assertEqualsIgnoringIds(
            new Enrich(
                EMPTY,
                PROCESSING_CMD_INPUT,
                null,
                Literal.keyword(EMPTY, "countries"),
                new EmptyAttribute(EMPTY),
                null,
                Map.of(),
                List.of()
            ),
            processingCommand("enrich countries")
        );

        assertEqualsIgnoringIds(
            new Enrich(
                EMPTY,
                PROCESSING_CMD_INPUT,
                null,
                Literal.keyword(EMPTY, "index-policy"),
                new UnresolvedAttribute(EMPTY, "field_underscore"),
                null,
                Map.of(),
                List.of()
            ),
            processingCommand("enrich index-policy ON field_underscore")
        );

        Enrich.Mode mode = randomFrom(Enrich.Mode.values());
        assertEqualsIgnoringIds(
            new Enrich(
                EMPTY,
                PROCESSING_CMD_INPUT,
                mode,
                Literal.keyword(EMPTY, "countries"),
                new UnresolvedAttribute(EMPTY, "country_code"),
                null,
                Map.of(),
                List.of()
            ),
            processingCommand("enrich _" + mode.name() + ":countries ON country_code")
        );

        expectError("from a | enrich countries on foo* ", "Using wildcards [*] in ENRICH WITH projections is not allowed, found [foo*]");
        expectError("from a | enrich countries on * ", "Using wildcards [*] in ENRICH WITH projections is not allowed, found [*]");
        expectError(
            "from a | enrich countries on foo with bar*",
            "Using wildcards [*] in ENRICH WITH projections is not allowed, found [bar*]"
        );
        expectError("from a | enrich countries on foo with *", "Using wildcards [*] in ENRICH WITH projections is not allowed, found [*]");
        expectError(
            "from a | enrich countries on foo with x = bar* ",
            "Using wildcards [*] in ENRICH WITH projections is not allowed, found [bar*]"
        );
        expectError(
            "from a | enrich countries on foo with x = * ",
            "Using wildcards [*] in ENRICH WITH projections is not allowed, found [*]"
        );
        expectError(
            "from a | enrich countries on foo with x* = bar ",
            "Using wildcards [*] in ENRICH WITH projections is not allowed, found [x*]"
        );
        expectError(
            "from a | enrich countries on foo with * = bar ",
            "Using wildcards [*] in ENRICH WITH projections is not allowed, found [*]"
        );
        expectError(
            "from a | enrich countries on foo . * ",
            "Using wildcards [*] in ENRICH WITH projections is not allowed, found [foo.*]"
        );
        expectError(
            "from a | enrich typo:countries on foo",
            "line 1:17: Unrecognized value [typo], ENRICH policy qualifier needs to be one of [_ANY, _COORDINATOR, _REMOTE]"
        );
    }

    public void testMvExpand() {
        LogicalPlan cmd = processingCommand("mv_expand a");
        assertEquals(MvExpand.class, cmd.getClass());
        MvExpand expand = (MvExpand) cmd;
        assertThat(expand.target(), equalToIgnoringIds(attribute("a")));
    }

    // see https://github.com/elastic/elasticsearch/issues/103331
    public void testKeepStarMvExpand() {
        try {
            String query = "from test | keep * | mv_expand a";
            var plan = query(query);
        } catch (UnresolvedException e) {
            fail(e, "Regression: https://github.com/elastic/elasticsearch/issues/103331");
        }

    }

    public void testUsageOfProject() {
        String query = "from test | project foo, bar";
        expectThrows(ParsingException.class, containsString("mismatched input 'project' expecting"), () -> query(query));
    }

    public void testInputParams() {
        LogicalPlan stm = query(
            "row x = ?, y = ?, a = ?, b = ?, c = ?, d = ?, e = ?-1, f = ?+1",
            new QueryParams(
                List.of(
                    paramAsConstant(null, 1),
                    paramAsConstant(null, "2"),
                    paramAsConstant(null, "2 days"),
                    paramAsConstant(null, "4 hours"),
                    paramAsConstant(null, "1.2.3"),
                    paramAsConstant(null, "127.0.0.1"),
                    paramAsConstant(null, 10),
                    paramAsConstant(null, 10)
                )
            )
        );
        assertThat(stm, instanceOf(Row.class));
        Row row = (Row) stm;
        assertThat(row.fields().size(), is(8));

        NamedExpression field = row.fields().get(0);
        assertThat(field.name(), is("x"));
        assertThat(field, instanceOf(Alias.class));
        Alias alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()), is(1));

        field = row.fields().get(1);
        assertThat(field.name(), is("y"));
        assertThat(field, instanceOf(Alias.class));
        alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()), is(toBytesRef("2")));

        field = row.fields().get(2);
        assertThat(field.name(), is("a"));
        assertThat(field, instanceOf(Alias.class));
        alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()), is(toBytesRef("2 days")));

        field = row.fields().get(3);
        assertThat(field.name(), is("b"));
        assertThat(field, instanceOf(Alias.class));
        alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()), is(toBytesRef("4 hours")));

        field = row.fields().get(4);
        assertThat(field.name(), is("c"));
        assertThat(field, instanceOf(Alias.class));
        alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()).getClass(), is(BytesRef.class));
        assertThat(alias.child().fold(FoldContext.small()), is(toBytesRef("1.2.3")));

        field = row.fields().get(5);
        assertThat(field.name(), is("d"));
        assertThat(field, instanceOf(Alias.class));
        alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()).getClass(), is(BytesRef.class));
        assertThat(alias.child().fold(FoldContext.small()), is(toBytesRef("127.0.0.1")));

        field = row.fields().get(6);
        assertThat(field.name(), is("e"));
        assertThat(field, instanceOf(Alias.class));
        alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()), is(9));

        field = row.fields().get(7);
        assertThat(field.name(), is("f"));
        assertThat(field, instanceOf(Alias.class));
        alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()), is(11));
    }

    public void testMissingInputParams() {
        expectError("row x = ?, y = ?", List.of(paramAsConstant(null, 1)), "Not enough actual parameters 1");

        if (EsqlCapabilities.Cap.DOUBLE_PARAMETER_MARKERS_FOR_IDENTIFIERS.isEnabled()) {
            expectError("from test | eval x = ??, y = ??", List.of(paramAsConstant(null, 1)), "Not enough actual parameters 1");
            expectError("from test | eval x = ??, y = ?", List.of(paramAsConstant(null, 1)), "Not enough actual parameters 1");
        }
    }

    public void testNamedParams() {
        LogicalPlan stm = query("row x=?name1, y = ?name1", new QueryParams(List.of(paramAsConstant("name1", 1))));
        assertThat(stm, instanceOf(Row.class));
        Row row = (Row) stm;
        assertThat(row.fields().size(), is(2));

        NamedExpression field = row.fields().get(0);
        assertThat(field.name(), is("x"));
        assertThat(field, instanceOf(Alias.class));
        Alias alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()), is(1));

        field = row.fields().get(1);
        assertThat(field.name(), is("y"));
        assertThat(field, instanceOf(Alias.class));
        alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()), is(1));
    }

    public void testInvalidNamedParams() {
        expectError(
            "from test | where x < ?n1 | eval y = ?n2",
            List.of(paramAsConstant("n1", 5)),
            "Unknown query parameter [n2], did you mean [n1]?"
        );

        expectError(
            "from test | where x < ?n1 | eval y = ?n2",
            List.of(paramAsConstant("n1", 5), paramAsConstant("n3", 5)),
            "Unknown query parameter [n2], did you mean any of [n3, n1]?"
        );

        expectError("from test | where x < ?@1", List.of(paramAsConstant("@1", 5)), "extraneous input '@1' expecting <EOF>");

        expectError("from test | where x < ?#1", List.of(paramAsConstant("#1", 5)), "token recognition error at: '#'");

        expectError("from test | where x < ?Å", List.of(paramAsConstant("Å", 5)), "line 1:24: token recognition error at: 'Å'");

        expectError("from test | eval x = ?Å", List.of(paramAsConstant("Å", 5)), "line 1:23: token recognition error at: 'Å'");

        if (EsqlCapabilities.Cap.DOUBLE_PARAMETER_MARKERS_FOR_IDENTIFIERS.isEnabled()) {
            expectError(
                "from test | where x < ???",
                List.of(paramAsConstant("n_1", 5), paramAsConstant("n_2", 5)),
                "extraneous input '?' expecting <EOF>"
            );
        } else {
            expectError(
                "from test | where x < ??",
                List.of(paramAsConstant("n_1", 5), paramAsConstant("n_2", 5)),
                "extraneous input '?' expecting <EOF>"
            );
        }
    }

    public void testPositionalParams() {
        LogicalPlan stm = query("row x=?1, y=?1", new QueryParams(List.of(paramAsConstant(null, 1))));
        assertThat(stm, instanceOf(Row.class));
        Row row = (Row) stm;
        assertThat(row.fields().size(), is(2));

        NamedExpression field = row.fields().get(0);
        assertThat(field.name(), is("x"));
        assertThat(field, instanceOf(Alias.class));
        Alias alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()), is(1));

        field = row.fields().get(1);
        assertThat(field.name(), is("y"));
        assertThat(field, instanceOf(Alias.class));
        alias = (Alias) field;
        assertThat(alias.child().fold(FoldContext.small()), is(1));
    }

    public void testInvalidPositionalParams() {
        expectError(
            "from test | where x < ?0",
            List.of(paramAsConstant(null, 5)),
            "No parameter is defined for position 0, did you mean position 1"
        );

        expectError(
            "from test | where x < ?2",
            List.of(paramAsConstant(null, 5)),
            "No parameter is defined for position 2, did you mean position 1"
        );

        expectError(
            "from test | where x < ?0 and y < ?2",
            List.of(paramAsConstant(null, 5)),
            "line 1:23: No parameter is defined for position 0, did you mean position 1?; "
                + "line 1:34: No parameter is defined for position 2, did you mean position 1?"
        );

        expectError(
            "from test | where x < ?0",
            List.of(paramAsConstant(null, 5), paramAsConstant(null, 10)),
            "No parameter is defined for position 0, did you mean any position between 1 and 2?"
        );
    }

    public void testParamInWhere() {
        LogicalPlan plan = query("from test | where x < ? |  limit 10", new QueryParams(List.of(paramAsConstant(null, 5))));
        assertThat(plan, instanceOf(Limit.class));
        Limit limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(10));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Filter.class));
        Filter w = (Filter) limit.children().get(0);
        assertThat(((Literal) w.condition().children().get(1)).value(), equalTo(5));
        assertThat(limit.children().get(0).children().size(), equalTo(1));
        assertThat(limit.children().get(0).children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query("from test | where x < ?n1 |  limit 10", new QueryParams(List.of(paramAsConstant("n1", 5))));
        assertThat(plan, instanceOf(Limit.class));
        limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(10));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Filter.class));
        w = (Filter) limit.children().get(0);
        assertThat(((Literal) w.condition().children().get(1)).value(), equalTo(5));
        assertThat(limit.children().get(0).children().size(), equalTo(1));
        assertThat(limit.children().get(0).children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query("from test | where x < ?_n1 |  limit 10", new QueryParams(List.of(paramAsConstant("_n1", 5))));
        assertThat(plan, instanceOf(Limit.class));
        limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(10));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Filter.class));
        w = (Filter) limit.children().get(0);
        assertThat(((Literal) w.condition().children().get(1)).value(), equalTo(5));
        assertThat(limit.children().get(0).children().size(), equalTo(1));
        assertThat(limit.children().get(0).children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query("from test | where x < ?1 |  limit 10", new QueryParams(List.of(paramAsConstant(null, 5))));
        assertThat(plan, instanceOf(Limit.class));
        limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(10));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Filter.class));
        w = (Filter) limit.children().get(0);
        assertThat(((Literal) w.condition().children().get(1)).value(), equalTo(5));
        assertThat(limit.children().get(0).children().size(), equalTo(1));
        assertThat(limit.children().get(0).children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query("from test | where x < ?__1 |  limit 10", new QueryParams(List.of(paramAsConstant("__1", 5))));
        assertThat(plan, instanceOf(Limit.class));
        limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(10));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Filter.class));
        w = (Filter) limit.children().get(0);
        assertThat(((Literal) w.condition().children().get(1)).value(), equalTo(5));
        assertThat(limit.children().get(0).children().size(), equalTo(1));
        assertThat(limit.children().get(0).children().get(0), instanceOf(UnresolvedRelation.class));
    }

    public void testParamInEval() {
        LogicalPlan plan = query(
            "from test | where x < ? | eval y = ? + ? |  limit 10",
            new QueryParams(List.of(paramAsConstant(null, 5), paramAsConstant(null, -1), paramAsConstant(null, 100)))
        );
        assertThat(plan, instanceOf(Limit.class));
        Limit limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(10));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Eval.class));
        Eval eval = (Eval) limit.children().get(0);
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left()).value(), equalTo(-1));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right()).value(), equalTo(100));
        Filter f = (Filter) eval.children().get(0);
        assertThat(((Literal) f.condition().children().get(1)).value(), equalTo(5));
        assertThat(f.children().size(), equalTo(1));
        assertThat(f.children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query(
            "from test | where x < ?n1 | eval y = ?n2 + ?n3 |  limit 10",
            new QueryParams(List.of(paramAsConstant("n1", 5), paramAsConstant("n2", -1), paramAsConstant("n3", 100)))
        );
        assertThat(plan, instanceOf(Limit.class));
        limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(10));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Eval.class));
        eval = (Eval) limit.children().get(0);
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left()).value(), equalTo(-1));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right()).value(), equalTo(100));
        f = (Filter) eval.children().get(0);
        assertThat(((Literal) f.condition().children().get(1)).value(), equalTo(5));
        assertThat(f.children().size(), equalTo(1));
        assertThat(f.children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query(
            "from test | where x < ?_n1 | eval y = ?_n2 + ?_n3 |  limit 10",
            new QueryParams(List.of(paramAsConstant("_n1", 5), paramAsConstant("_n2", -1), paramAsConstant("_n3", 100)))
        );
        assertThat(plan, instanceOf(Limit.class));
        limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(10));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Eval.class));
        eval = (Eval) limit.children().get(0);
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left()).value(), equalTo(-1));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right()).value(), equalTo(100));
        f = (Filter) eval.children().get(0);
        assertThat(((Literal) f.condition().children().get(1)).value(), equalTo(5));
        assertThat(f.children().size(), equalTo(1));
        assertThat(f.children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query(
            "from test | where x < ?1 | eval y = ?2 + ?1 |  limit 10",
            new QueryParams(List.of(paramAsConstant(null, 5), paramAsConstant(null, -1)))
        );
        assertThat(plan, instanceOf(Limit.class));
        limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(10));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Eval.class));
        eval = (Eval) limit.children().get(0);
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left()).value(), equalTo(-1));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right()).value(), equalTo(5));
        f = (Filter) eval.children().get(0);
        assertThat(((Literal) f.condition().children().get(1)).value(), equalTo(5));
        assertThat(f.children().size(), equalTo(1));
        assertThat(f.children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query(
            "from test | where x < ?_1 | eval y = ?_2 + ?_1 |  limit 10",
            new QueryParams(List.of(paramAsConstant("_1", 5), paramAsConstant("_2", -1)))
        );
        assertThat(plan, instanceOf(Limit.class));
        limit = (Limit) plan;
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(10));
        assertThat(limit.children().size(), equalTo(1));
        assertThat(limit.children().get(0), instanceOf(Eval.class));
        eval = (Eval) limit.children().get(0);
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left()).value(), equalTo(-1));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right()).value(), equalTo(5));
        f = (Filter) eval.children().get(0);
        assertThat(((Literal) f.condition().children().get(1)).value(), equalTo(5));
        assertThat(f.children().size(), equalTo(1));
        assertThat(f.children().get(0), instanceOf(UnresolvedRelation.class));
    }

    public void testParamInAggFunction() {
        LogicalPlan plan = query(
            "from test | where x < ? | eval y = ? + ? |  stats count(?) by z",
            new QueryParams(
                List.of(paramAsConstant(null, 5), paramAsConstant(null, -1), paramAsConstant(null, 100), paramAsConstant(null, "*"))
            )
        );
        assertThat(plan, instanceOf(Aggregate.class));
        Aggregate agg = (Aggregate) plan;
        assertThat(((Literal) agg.aggregates().get(0).children().get(0).children().get(0)).value(), equalTo(toBytesRef("*")));
        assertThat(agg.child(), instanceOf(Eval.class));
        assertThat(agg.children().size(), equalTo(1));
        assertThat(agg.children().get(0), instanceOf(Eval.class));
        Eval eval = (Eval) agg.children().get(0);
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left()).value(), equalTo(-1));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right()).value(), equalTo(100));
        Filter f = (Filter) eval.children().get(0);
        assertThat(((Literal) f.condition().children().get(1)).value(), equalTo(5));
        assertThat(f.children().size(), equalTo(1));
        assertThat(f.children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query(
            "from test | where x < ?n1 | eval y = ?n2 + ?n3 |  stats count(?n4) by z",
            new QueryParams(
                List.of(paramAsConstant("n1", 5), paramAsConstant("n2", -1), paramAsConstant("n3", 100), paramAsConstant("n4", "*"))
            )
        );
        assertThat(plan, instanceOf(Aggregate.class));
        agg = (Aggregate) plan;
        assertThat(((Literal) agg.aggregates().get(0).children().get(0).children().get(0)).value(), equalTo(toBytesRef("*")));
        assertThat(agg.child(), instanceOf(Eval.class));
        assertThat(agg.children().size(), equalTo(1));
        assertThat(agg.children().get(0), instanceOf(Eval.class));
        eval = (Eval) agg.children().get(0);
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left()).value(), equalTo(-1));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right()).value(), equalTo(100));
        f = (Filter) eval.children().get(0);
        assertThat(((Literal) f.condition().children().get(1)).value(), equalTo(5));
        assertThat(f.children().size(), equalTo(1));
        assertThat(f.children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query(
            "from test | where x < ?_n1 | eval y = ?_n2 + ?_n3 |  stats count(?_n4) by z",
            new QueryParams(
                List.of(paramAsConstant("_n1", 5), paramAsConstant("_n2", -1), paramAsConstant("_n3", 100), paramAsConstant("_n4", "*"))
            )
        );
        assertThat(plan, instanceOf(Aggregate.class));
        agg = (Aggregate) plan;
        assertThat(((Literal) agg.aggregates().get(0).children().get(0).children().get(0)).value(), equalTo(toBytesRef("*")));
        assertThat(agg.child(), instanceOf(Eval.class));
        assertThat(agg.children().size(), equalTo(1));
        assertThat(agg.children().get(0), instanceOf(Eval.class));
        eval = (Eval) agg.children().get(0);
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left()).value(), equalTo(-1));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right()).value(), equalTo(100));
        f = (Filter) eval.children().get(0);
        assertThat(((Literal) f.condition().children().get(1)).value(), equalTo(5));
        assertThat(f.children().size(), equalTo(1));
        assertThat(f.children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query(
            "from test | where x < ?1 | eval y = ?2 + ?1 |  stats count(?3) by z",
            new QueryParams(List.of(paramAsConstant(null, 5), paramAsConstant(null, -1), paramAsConstant(null, "*")))
        );
        assertThat(plan, instanceOf(Aggregate.class));
        agg = (Aggregate) plan;
        assertThat(((Literal) agg.aggregates().get(0).children().get(0).children().get(0)).value(), equalTo(toBytesRef("*")));
        assertThat(agg.child(), instanceOf(Eval.class));
        assertThat(agg.children().size(), equalTo(1));
        assertThat(agg.children().get(0), instanceOf(Eval.class));
        eval = (Eval) agg.children().get(0);
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left()).value(), equalTo(-1));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right()).value(), equalTo(5));
        f = (Filter) eval.children().get(0);
        assertThat(((Literal) f.condition().children().get(1)).value(), equalTo(5));
        assertThat(f.children().size(), equalTo(1));
        assertThat(f.children().get(0), instanceOf(UnresolvedRelation.class));

        plan = query(
            "from test | where x < ?_1 | eval y = ?_2 + ?_1 |  stats count(?_3) by z",
            new QueryParams(List.of(paramAsConstant("_1", 5), paramAsConstant("_2", -1), paramAsConstant("_3", "*")))
        );
        assertThat(plan, instanceOf(Aggregate.class));
        agg = (Aggregate) plan;
        assertThat(((Literal) agg.aggregates().get(0).children().get(0).children().get(0)).value(), equalTo(toBytesRef("*")));
        assertThat(agg.child(), instanceOf(Eval.class));
        assertThat(agg.children().size(), equalTo(1));
        assertThat(agg.children().get(0), instanceOf(Eval.class));
        eval = (Eval) agg.children().get(0);
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left()).value(), equalTo(-1));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right()).value(), equalTo(5));
        f = (Filter) eval.children().get(0);
        assertThat(((Literal) f.condition().children().get(1)).value(), equalTo(5));
        assertThat(f.children().size(), equalTo(1));
        assertThat(f.children().get(0), instanceOf(UnresolvedRelation.class));
    }

    public void testParamMixed() {
        Map<List<String>, String> mixedParams = new HashMap<>(
            Map.ofEntries(
                Map.entry(List.of("?", "?n2", "?n3"), "named and anonymous"),
                Map.entry(List.of("?", "?_n2", "?n3"), "named and anonymous"),
                Map.entry(List.of("?1", "?n2", "?_n3"), "named and positional"),
                Map.entry(List.of("?", "?2", "?n3"), "positional and anonymous")
            )
        );

        if (EsqlCapabilities.Cap.DOUBLE_PARAMETER_MARKERS_FOR_IDENTIFIERS.isEnabled()) {
            mixedParams.put(List.of("??", "??n2", "??n3"), "named and anonymous");
            mixedParams.put(List.of("?", "??_n2", "?n3"), "named and anonymous");
            mixedParams.put(List.of("??1", "?n2", "?_n3"), "named and positional");
            mixedParams.put(List.of("?", "??2", "?n3"), "positional and anonymous");
        }
        for (Map.Entry<List<String>, String> mixedParam : mixedParams.entrySet()) {
            List<String> params = mixedParam.getKey();
            String errorMessage = mixedParam.getValue();
            String query = LoggerMessageFormat.format(
                null,
                "from test | where x < {} | eval y = {}() + {}",
                params.get(0),
                params.get(1),
                params.get(2)
            );
            expectError(
                query,
                List.of(paramAsConstant("n1", "f1"), paramAsConstant("n2", "fn2"), paramAsConstant("n3", "f3")),
                "Inconsistent parameter declaration, "
                    + "use one of positional, named or anonymous params but not a combination of "
                    + errorMessage
            );
        }
    }

    public void testIntervalParam() {
        LogicalPlan stm = query(
            "row x = ?1::datetime | eval y = ?1::datetime + ?2::date_period",
            new QueryParams(List.of(paramAsConstant("datetime", "2024-01-01"), paramAsConstant("date_period", "3 days")))
        );
        assertThat(stm, instanceOf(Eval.class));
        Eval eval = (Eval) stm;
        assertThat(eval.fields().size(), is(1));

        NamedExpression field = eval.fields().get(0);
        assertThat(field.name(), is("y"));
        assertThat(field, instanceOf(Alias.class));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).left().children().get(0)).value(), equalTo(toBytesRef("2024-01-01")));
        assertThat(((Literal) ((Add) eval.fields().get(0).child()).right().children().get(0)).value(), equalTo(toBytesRef("3 days")));
    }

    public void testParamForIdentifier() {
        // TODO will be replaced by testDoubleParamsForIdentifier after providing an identifier with a single parameter marker is deprecated
        // field names can appear in eval/where/stats/sort/keep/drop/rename/dissect/grok/enrich/mvexpand
        // eval, where
        assertEqualsIgnoringIds(
            new Limit(
                EMPTY,
                new Literal(EMPTY, 1, INTEGER),
                new Filter(
                    EMPTY,
                    new Eval(EMPTY, relation("test"), List.of(new Alias(EMPTY, "x", function("toString", List.of(attribute("f1.")))))),
                    new Equals(EMPTY, attribute("f1."), attribute("f.2"))
                )
            ),
            query(
                """
                    from test
                    | eval ?f0 = ?fn1(?f1)
                    | where ?f1 == ?f2
                    | limit 1""",
                new QueryParams(
                    List.of(
                        paramAsIdentifier("f0", "x"),
                        paramAsIdentifier("f1", "f1."),
                        paramAsIdentifier("f2", "f.2"),
                        paramAsIdentifier("fn1", "toString")
                    )
                )
            )
        );

        assertEqualsIgnoringIds(
            new Limit(
                EMPTY,
                new Literal(EMPTY, 1, INTEGER),
                new Filter(
                    EMPTY,
                    new Eval(EMPTY, relation("test"), List.of(new Alias(EMPTY, "x", function("toString", List.of(attribute("f1..f.2")))))),
                    new Equals(EMPTY, attribute("f3.*.f.4."), attribute("f.5.*.f.*.6"))
                )
            ),
            query(
                """
                    from test
                    | eval ?f0 = ?fn1(?f1.?f2)
                    | where ?f3.?f4 == ?f5.?f6
                    | limit 1""",
                new QueryParams(
                    List.of(
                        paramAsIdentifier("f0", "x"),
                        paramAsIdentifier("f1", "f1."),
                        paramAsIdentifier("f2", "f.2"),
                        paramAsIdentifier("f3", "f3.*"),
                        paramAsIdentifier("f4", "f.4."),
                        paramAsIdentifier("f5", "f.5.*"),
                        paramAsIdentifier("f6", "f.*.6"),
                        paramAsIdentifier("fn1", "toString")
                    )
                )
            )
        );

        // stats, sort, mv_expand
        assertEqualsIgnoringIds(
            new MvExpand(
                EMPTY,
                new OrderBy(
                    EMPTY,
                    new Aggregate(
                        EMPTY,
                        relation("test"),
                        List.of(attribute("f.4.")),
                        List.of(new Alias(EMPTY, "y", function("count", List.of(attribute("f3.*")))), attribute("f.4."))
                    ),
                    List.of(new Order(EMPTY, attribute("f.5.*"), Order.OrderDirection.ASC, Order.NullsPosition.LAST))
                ),
                attribute("f.6*"),
                attribute("f.6*")
            ),
            query(
                """
                    from test
                    | stats y = ?fn2(?f3) by ?f4
                    | sort ?f5
                    | mv_expand ?f6""",
                new QueryParams(
                    List.of(
                        paramAsIdentifier("f3", "f3.*"),
                        paramAsIdentifier("f4", "f.4."),
                        paramAsIdentifier("f5", "f.5.*"),
                        paramAsIdentifier("f6", "f.6*"),
                        paramAsIdentifier("fn2", "count")
                    )
                )
            )
        );

        assertEqualsIgnoringIds(
            new MvExpand(
                EMPTY,
                new OrderBy(
                    EMPTY,
                    new Aggregate(
                        EMPTY,
                        relation("test"),
                        List.of(attribute("f.9.f10.*")),
                        List.of(new Alias(EMPTY, "y", function("count", List.of(attribute("f.7*.f8.")))), attribute("f.9.f10.*"))
                    ),
                    List.of(new Order(EMPTY, attribute("f.11..f.12.*"), Order.OrderDirection.ASC, Order.NullsPosition.LAST))
                ),
                attribute("f.*.13.f.14*"),
                attribute("f.*.13.f.14*")
            ),
            query(
                """
                    from test
                    | stats y = ?fn2(?f7.?f8) by ?f9.?f10
                    | sort ?f11.?f12
                    | mv_expand ?f13.?f14""",
                new QueryParams(
                    List.of(
                        paramAsIdentifier("f7", "f.7*"),
                        paramAsIdentifier("f8", "f8."),
                        paramAsIdentifier("f9", "f.9"),
                        paramAsIdentifier("f10", "f10.*"),
                        paramAsIdentifier("f11", "f.11."),
                        paramAsIdentifier("f12", "f.12.*"),
                        paramAsIdentifier("f13", "f.*.13"),
                        paramAsIdentifier("f14", "f.14*"),
                        paramAsIdentifier("fn2", "count")
                    )
                )
            )
        );

        // keep, drop, rename, grok, dissect
        LogicalPlan plan = query(
            """
                from test | keep ?f1, ?f2 | drop ?f3, ?f4 | dissect ?f5 "%{bar}" | grok ?f6 "%{WORD:foo}" | rename ?f7 as ?f8 | limit 1""",
            new QueryParams(
                List.of(
                    paramAsIdentifier("f1", "f.1.*"),
                    paramAsIdentifier("f2", "f.2"),
                    paramAsIdentifier("f3", "f3."),
                    paramAsIdentifier("f4", "f4.*"),
                    paramAsIdentifier("f5", "f.5*"),
                    paramAsIdentifier("f6", "f.6."),
                    paramAsIdentifier("f7", "f7*."),
                    paramAsIdentifier("f8", "f.8")
                )
            )
        );
        Limit limit = as(plan, Limit.class);
        Rename rename = as(limit.child(), Rename.class);
        assertEqualsIgnoringIds(rename.renamings(), List.of(new Alias(EMPTY, "f.8", attribute("f7*."))));
        Grok grok = as(rename.child(), Grok.class);
        assertEqualsIgnoringIds(grok.input(), attribute("f.6."));
        assertEquals("%{WORD:foo}", grok.parser().pattern());
        assertEqualsIgnoringIds(List.of(referenceAttribute("foo", KEYWORD)), grok.extractedFields());
        Dissect dissect = as(grok.child(), Dissect.class);
        assertEqualsIgnoringIds(dissect.input(), attribute("f.5*"));
        assertEquals("%{bar}", dissect.parser().pattern());
        assertEquals("", dissect.parser().appendSeparator());
        assertEqualsIgnoringIds(List.of(referenceAttribute("bar", KEYWORD)), dissect.extractedFields());
        Drop drop = as(dissect.child(), Drop.class);
        List<? extends NamedExpression> removals = drop.removals();
        assertEqualsIgnoringIds(removals, List.of(attribute("f3."), attribute("f4.*")));
        Keep keep = as(drop.child(), Keep.class);
        assertEqualsIgnoringIds(keep.projections(), List.of(attribute("f.1.*"), attribute("f.2")));

        plan = query(
            """
                from test | keep ?f1.?f2 | drop ?f3.?f4
                | dissect ?f5.?f6 "%{bar}" | grok ?f7.?f8 "%{WORD:foo}"
                | rename ?f9.?f10 as ?f11.?f12
                | limit 1""",
            new QueryParams(
                List.of(
                    paramAsIdentifier("f1", "f.1.*"),
                    paramAsIdentifier("f2", "f.2"),
                    paramAsIdentifier("f3", "f3."),
                    paramAsIdentifier("f4", "f4.*"),
                    paramAsIdentifier("f5", "f.5*"),
                    paramAsIdentifier("f6", "f.6."),
                    paramAsIdentifier("f7", "f7*."),
                    paramAsIdentifier("f8", "f.8"),
                    paramAsIdentifier("f9", "f.9*"),
                    paramAsIdentifier("f10", "f.10."),
                    paramAsIdentifier("f11", "f11*."),
                    paramAsIdentifier("f12", "f.12")
                )
            )
        );
        limit = as(plan, Limit.class);
        rename = as(limit.child(), Rename.class);
        assertEqualsIgnoringIds(rename.renamings(), List.of(new Alias(EMPTY, "f11*..f.12", attribute("f.9*.f.10."))));
        grok = as(rename.child(), Grok.class);
        assertEqualsIgnoringIds(grok.input(), attribute("f7*..f.8"));
        assertEquals("%{WORD:foo}", grok.parser().pattern());
        assertEqualsIgnoringIds(List.of(referenceAttribute("foo", KEYWORD)), grok.extractedFields());
        dissect = as(grok.child(), Dissect.class);
        assertEqualsIgnoringIds(dissect.input(), attribute("f.5*.f.6."));
        assertEquals("%{bar}", dissect.parser().pattern());
        assertEquals("", dissect.parser().appendSeparator());
        assertEqualsIgnoringIds(List.of(referenceAttribute("bar", KEYWORD)), dissect.extractedFields());
        drop = as(dissect.child(), Drop.class);
        removals = drop.removals();
        assertEqualsIgnoringIds(removals, List.of(attribute("f3..f4.*")));
        keep = as(drop.child(), Keep.class);
        assertEqualsIgnoringIds(keep.projections(), List.of(attribute("f.1.*.f.2")));

        // enrich
        assertEqualsIgnoringIds(
            new Enrich(
                EMPTY,
                relation("idx1"),
                null,
                Literal.keyword(EMPTY, "idx2"),
                attribute("f.1.*"),
                null,
                Map.of(),
                List.of(new Alias(EMPTY, "f.2", attribute("f.3*")))
            ),
            query(
                "from idx1 | ENRICH idx2 ON ?f1 WITH ?f2 = ?f3",
                new QueryParams(List.of(paramAsIdentifier("f1", "f.1.*"), paramAsIdentifier("f2", "f.2"), paramAsIdentifier("f3", "f.3*")))
            )
        );

        assertEqualsIgnoringIds(
            new Enrich(
                EMPTY,
                relation("idx1"),
                null,
                Literal.keyword(EMPTY, "idx2"),
                attribute("f.1.*.f.2"),
                null,
                Map.of(),
                List.of(new Alias(EMPTY, "f.3*.f.4.*", attribute("f.5.f.6*")))
            ),
            query(
                "from idx1 | ENRICH idx2 ON ?f1.?f2 WITH ?f3.?f4 = ?f5.?f6",
                new QueryParams(
                    List.of(
                        paramAsIdentifier("f1", "f.1.*"),
                        paramAsIdentifier("f2", "f.2"),
                        paramAsIdentifier("f3", "f.3*"),
                        paramAsIdentifier("f4", "f.4.*"),
                        paramAsIdentifier("f5", "f.5"),
                        paramAsIdentifier("f6", "f.6*")
                    )
                )
            )
        );
    }

    public void testParamForIdentifierPattern() {
        // name patterns can appear in keep and drop
        // all patterns
        LogicalPlan plan = query(
            "from test | keep ?f1, ?f2 | drop ?f3, ?f4",
            new QueryParams(
                List.of(
                    paramAsPattern("f1", "f*1."),
                    paramAsPattern("f2", "f.2*"),
                    paramAsPattern("f3", "f3.*"),
                    paramAsPattern("f4", "f.4.*")
                )
            )
        );

        Drop drop = as(plan, Drop.class);
        List<? extends NamedExpression> removals = drop.removals();
        assertEquals(removals.size(), 2);
        UnresolvedNamePattern up = as(removals.get(0), UnresolvedNamePattern.class);
        assertEquals(up.name(), "f3.*");
        assertEquals(up.pattern(), "f3.*");
        up = as(removals.get(1), UnresolvedNamePattern.class);
        assertEquals(up.name(), "f.4.*");
        assertEquals(up.pattern(), "f.4.*");
        Keep keep = as(drop.child(), Keep.class);
        assertEquals(keep.projections().size(), 2);
        up = as(keep.projections().get(0), UnresolvedNamePattern.class);
        assertEquals(up.name(), "f*1.");
        assertEquals(up.pattern(), "f*1.");
        up = as(keep.projections().get(1), UnresolvedNamePattern.class);
        assertEquals(up.name(), "f.2*");
        assertEquals(up.pattern(), "f.2*");
        UnresolvedRelation ur = as(keep.child(), UnresolvedRelation.class);
        assertEqualsIgnoringIds(ur, relation("test"));

        plan = query(
            "from test | keep ?f1.?f2 | drop ?f3.?f4",
            new QueryParams(
                List.of(
                    paramAsPattern("f1", "f*1."),
                    paramAsPattern("f2", "f.2*"),
                    paramAsPattern("f3", "f3.*"),
                    paramAsPattern("f4", "f.4.*")
                )
            )
        );

        drop = as(plan, Drop.class);
        removals = drop.removals();
        assertEquals(removals.size(), 1);
        up = as(removals.get(0), UnresolvedNamePattern.class);
        assertEquals(up.name(), "f3.*.f.4.*");
        assertEquals(up.pattern(), "f3.*.f.4.*");
        keep = as(drop.child(), Keep.class);
        assertEquals(keep.projections().size(), 1);
        up = as(keep.projections().get(0), UnresolvedNamePattern.class);
        assertEquals(up.name(), "f*1..f.2*");
        assertEquals(up.pattern(), "f*1..f.2*");
        ur = as(keep.child(), UnresolvedRelation.class);
        assertEqualsIgnoringIds(ur, relation("test"));

        // mixed names and patterns
        plan = query(
            "from test | keep ?f1.?f2 | drop ?f3.?f4",
            new QueryParams(
                List.of(
                    paramAsPattern("f1", "f*1."),
                    paramAsPattern("f2", "`f.2*`*"),
                    paramAsPattern("f3", "f3.*"),
                    paramAsIdentifier("f4", "f.4.*")
                )
            )
        );

        drop = as(plan, Drop.class);
        removals = drop.removals();
        assertEquals(removals.size(), 1);
        up = as(removals.get(0), UnresolvedNamePattern.class);
        assertEquals("f3.*.f.4.*", up.name());
        assertEquals("f3.*.`f.4.*`", up.pattern());
        keep = as(drop.child(), Keep.class);
        assertEquals(keep.projections().size(), 1);
        up = as(keep.projections().get(0), UnresolvedNamePattern.class);
        assertEquals("f*1..f.2**", up.name());
        assertEquals("f*1..`f.2*`*", up.pattern());
        ur = as(keep.child(), UnresolvedRelation.class);
        assertEqualsIgnoringIds(ur, relation("test"));
    }

    public void testParamInInvalidPosition() {
        // param for pattern is not supported in eval/where/stats/sort/rename/dissect/grok/enrich/mvexpand
        // where/stats/sort/dissect/grok are covered in RestEsqlTestCase
        List<String> invalidParamPositions = List.of("eval ?f1 = 1", "stats x = ?f1(*)", "mv_expand ?f1", "rename ?f1 as ?f2");
        for (String invalidParamPosition : invalidParamPositions) {
            for (String pattern : List.of("f1*", "*", "`f1*`", "`*`")) {
                // pattern is not supported
                expectError(
                    "from test | " + invalidParamPosition,
                    List.of(paramAsPattern("f1", pattern), paramAsPattern("f2", "f*2")),
                    invalidParamPosition.contains("rename")
                        ? "Using wildcards [*] in RENAME is not allowed [?f1 as ?f2]"
                        : "Query parameter [?f1][" + pattern + "] declared as a pattern, cannot be used as an identifier"
                );
                // constant is not supported
                expectError(
                    "from test | " + invalidParamPosition,
                    List.of(paramAsConstant("f1", pattern), paramAsConstant("f2", "f*2")),
                    invalidParamPosition.contains("rename")
                        ? "Query parameter [?f2] with value [f*2] declared as a constant, cannot be used as an identifier or pattern"
                        : "Query parameter [?f1] with value [" + pattern + "] declared as a constant, cannot be used as an identifier"
                );
            }
            // null params: rejected via unresolvedAttributeNameInParam for eval/stats/mv_expand
            // (those positions use visitIdentifierOrParameter, not visitQualifiedNamePattern).
            // For RENAME, KEEP, DROP, and ENRICH, the null param goes through visitQualifiedNamePattern
            // which silently skips the empty segment; see testNullParamInIdentifierPatternPosition.
            if (invalidParamPosition.contains("rename") == false) {
                expectError(
                    "from test | " + invalidParamPosition,
                    List.of(paramAsConstant("f1", null), paramAsConstant("f2", null)),
                    "Query parameter [?f1] is null or undefined"
                );
            }
        }
        // double-parameter markers (??): null param produces a "is null" error rather than an NPE or empty identifier
        if (EsqlCapabilities.Cap.DOUBLE_PARAMETER_MARKERS_FOR_IDENTIFIERS.isEnabled()) {
            for (String identifierPosition : List.of("drop ??f1", "keep ??f1", "rename ??f1 as color")) {
                expectError("from test | " + identifierPosition, List.of(paramAsConstant("f1", null)), "Query parameter [??f1] is null");
            }
        }
        // enrich with wildcard as pattern or constant is not supported
        String enrich = "ENRICH idx2 ON ?f1 WITH ?f2 = ?f3";
        for (String pattern : List.of("f.1.*", "*")) {
            expectError(
                "from idx1 | " + enrich,
                List.of(paramAsPattern("f1", pattern), paramAsIdentifier("f2", "f.2"), paramAsIdentifier("f3", "f.3*")),
                "Using wildcards [*] in ENRICH WITH projections is not allowed, found [" + pattern + "]"
            );
            expectError(
                "from idx1 | " + enrich,
                List.of(paramAsConstant("f1", pattern), paramAsIdentifier("f2", "f.2"), paramAsIdentifier("f3", "f.3*")),
                "Query parameter [?f1] with value [" + pattern + "] declared as a constant, cannot be used as an identifier or pattern"
            );
        }
    }

    /**
     * Null params in RENAME/KEEP/DROP/ENRICH identifier-pattern positions are silently skipped
     * by {@code visitQualifiedNamePattern}, so no {@code ParsingException} is thrown at parse time.
     * This is a bug, but we can't fix it without breaking some queries.
     * <p>
     * Contrast with eval/stats/mv_expand which use {@code unresolvedAttributeNameInParam} and
     * do produce a parse-time error for null params.
     */
    public void testNullParamInIdentifierPatternPosition() {
        List<QueryParam> params = List.of(paramAsConstant("f1", null), paramAsConstant("f2", null));
        for (String cmd : List.of(
            "rename ?f1 as color",
            "rename foo as ?f2",
            "rename ?f1 as ?f2",
            "keep ?f1",
            "drop ?f1",
            "enrich idx2 ON ?f1"
        )) {
            assertNotNull(query("from test | " + cmd, new QueryParams(params)));
        }
        // ENRICH WITH: null param as alias or field name
        assertNotNull(query("from idx1 | enrich idx2 ON f1 WITH ?f2", new QueryParams(List.of(paramAsConstant("f2", null)))));
        assertNotNull(query("from idx1 | enrich idx2 ON f1 WITH ?f2 = src_field", new QueryParams(List.of(paramAsConstant("f2", null)))));
        assertNotNull(query("from idx1 | enrich idx2 ON f1 WITH dst = ?f3", new QueryParams(List.of(paramAsConstant("f3", null)))));
    }

    public void testMissingParam() {
        // cover all processing commands eval/where/stats/sort/rename/dissect/grok/enrich/mvexpand/keep/drop
        String error = "Unknown query parameter [f1], did you mean [f4]?";
        String errorMvExpandFunctionNameCommandOption = "Query parameter [?f1] is null or undefined, cannot be used as an identifier";
        List<String> missingParamGroupA = List.of(
            "eval x = ?f1",
            "where ?f1 == \"a\"",
            "stats x = count(?f1)",
            "sort ?f1",
            "rename ?f1 as ?f2",
            "dissect ?f1 \"%{bar}\"",
            "grok ?f1 \"%{WORD:foo}\"",
            "enrich idx2 ON ?f1 WITH ?f2 = ?f3",
            "keep ?f1",
            "drop ?f1"
        );
        List<String> missingParamGroupB = List.of("eval x = ?f1(f1)", "mv_expand ?f1");
        for (String missingParam : Stream.concat(missingParamGroupA.stream(), missingParamGroupB.stream()).toList()) {
            for (String identifierOrPattern : List.of("identifier", "identifierpattern")) {
                expectError(
                    "from test | " + missingParam,
                    List.of(identifierOrPattern.equals("identifier") ? paramAsIdentifier("f4", "f1*") : paramAsPattern("f4", "f1*")),
                    missingParamGroupB.contains(missingParam) ? errorMvExpandFunctionNameCommandOption : error
                );
            }
            if (EsqlCapabilities.Cap.DOUBLE_PARAMETER_MARKERS_FOR_IDENTIFIERS.isEnabled()) {
                expectError("from test | " + missingParam.replace("?", "??"), List.of(paramAsConstant("f4", "f1*")), error);
            }
        }
    }

    public void testFieldContainingDotsAndNumbers() {
        LogicalPlan where = processingCommand("where `a.b.1m.4321`");
        assertThat(where, instanceOf(Filter.class));
        Filter w = (Filter) where;
        assertThat(w.child(), equalToIgnoringIds(PROCESSING_CMD_INPUT));
        assertThat(Expressions.name(w.condition()), equalTo("a.b.1m.4321"));
    }

    public void testFieldQualifiedName() {
        LogicalPlan where = processingCommand("where a.b.`1m`.`4321`");
        assertThat(where, instanceOf(Filter.class));
        Filter w = (Filter) where;
        assertThat(w.child(), equalToIgnoringIds(PROCESSING_CMD_INPUT));
        assertThat(Expressions.name(w.condition()), equalTo("a.b.1m.4321"));
    }

    public void testDottedColumnUnquotedAndQuotedAreTheSameName() {
        // Nested parquet source.ip and a flat leaf named "source.ip" are both written
        // source.ip in ES|QL. Backticks do not pick the literal leaf; the file schema does.
        Filter unquoted = as(processingCommand("where source.ip == \"188.166.20.77\""), Filter.class);
        Filter quoted = as(processingCommand("where `source.ip` == \"188.166.20.77\""), Filter.class);
        Equals unquotedEq = as(unquoted.condition(), Equals.class);
        Equals quotedEq = as(quoted.condition(), Equals.class);
        assertThat(Expressions.name(unquotedEq.left()), equalTo("source.ip"));
        assertThat(Expressions.name(quotedEq.left()), equalTo("source.ip"));
    }

    public void testQuotedName() {
        // row `my-field`=123 | stats count(`my-field`) | eval x = `count(`my-field`)`
        LogicalPlan plan = processingCommand("stats count(`my-field`) |  keep `count(``my-field``)`");
        var project = as(plan, Project.class);
        assertThat(Expressions.names(project.projections()), contains("count(`my-field`)"));
    }

    private void assertStringAsIndexPattern(String string, String statement) {
        if (Build.current().isSnapshot() == false && statement.startsWith("TS ")) {
            expectThrows(ParsingException.class, containsString("mismatched input 'TS' expecting {"), () -> query(statement));
            return;
        }
        LogicalPlan from = query(statement);
        assertThat(from, instanceOf(UnresolvedRelation.class));
        UnresolvedRelation table = (UnresolvedRelation) from;
        assertThat(table.indexPattern().indexPattern(), is(string));
    }

    private void assertStringAsLookupIndexPattern(String string, String statement) {
        if (Build.current().isSnapshot() == false) {
            expectThrows(
                ParsingException.class,
                containsString("line 1:14: LOOKUP_🐔 is in preview and only available in SNAPSHOT build"),
                () -> query(statement)
            );
            return;
        }
        var plan = query(statement);
        var lookup = as(plan, Lookup.class);
        var tableName = as(lookup.tableName(), Literal.class);
        assertThat(tableName.fold(FoldContext.small()), equalTo(toBytesRef(string)));
    }

    public void testIdPatternUnquoted() {
        var string = "regularString";
        assertThat(breakIntoFragments(string), contains(string));
    }

    public void testIdPatternQuoted() {
        var string = "`escaped string`";
        assertThat(breakIntoFragments(string), contains(string));
    }

    public void testIdPatternQuotedWithDoubleBackticks() {
        var string = "`escaped``string`";
        assertThat(breakIntoFragments(string), contains(string));
    }

    public void testIdPatternUnquotedAndQuoted() {
        var string = "this`is`a`mix`of`ids`";
        assertThat(breakIntoFragments(string), contains("this", "`is`", "a", "`mix`", "of", "`ids`"));
    }

    public void testIdPatternQuotedTraling() {
        var string = "`foo`*";
        assertThat(breakIntoFragments(string), contains("`foo`", "*"));
    }

    public void testIdPatternWithDoubleQuotedStrings() {
        var string = "`this``is`a`quoted `` string``with`backticks";
        assertThat(breakIntoFragments(string), contains("`this``is`", "a", "`quoted `` string``with`", "backticks"));
    }

    public void testSpaceNotAllowedInIdPattern() {
        expectError("ROW a = 1| RENAME a AS this is `not okay`", "mismatched input 'is' expecting {<EOF>, '|', ',', '.'}");
    }

    public void testEnrichOnMatchField() {
        var plan = query("ROW a = \"1\" | ENRICH languages_policy ON a WITH ```name``* = language_name`");
        var enrich = as(plan, Enrich.class);
        var lists = enrich.enrichFields();
        assertThat(lists, hasSize(1));
        var ua = as(lists.get(0), UnresolvedAttribute.class);
        assertThat(ua.name(), is("`name`* = language_name"));
    }

    public void testInlineConvertWithNonexistentType() {
        expectError("ROW 1::doesnotexist", "line 1:8: Unknown data type named [doesnotexist]");
        expectError("ROW \"1\"::doesnotexist", "line 1:10: Unknown data type named [doesnotexist]");
        expectError("ROW false::doesnotexist", "line 1:12: Unknown data type named [doesnotexist]");
        expectError("ROW abs(1)::doesnotexist", "line 1:13: Unknown data type named [doesnotexist]");
        expectError("ROW (1+2)::doesnotexist", "line 1:12: Unknown data type named [doesnotexist]");
    }

    public void testLookup() {
        String query = "ROW a = 1 | LOOKUP_🐔 t ON j";
        if (Build.current().isSnapshot() == false) {
            expectThrows(ParsingException.class, containsString("line 1:13: mismatched input 'LOOKUP_🐔' expecting {"), () -> query(query));
            return;
        }
        var plan = query(query);
        var lookup = as(plan, Lookup.class);
        var tableName = as(lookup.tableName(), Literal.class);
        assertThat(tableName.fold(FoldContext.small()), equalTo(toBytesRef("t")));
        assertThat(lookup.matchFields(), hasSize(1));
        var matchField = as(lookup.matchFields().get(0), UnresolvedAttribute.class);
        assertThat(matchField.name(), equalTo("j"));
    }

    public void testInlineConvertUnsupportedType() {
        expectError("ROW 3::BYTE", "line 1:5: Unsupported conversion to type [BYTE]");
    }

    public void testMetricsWithoutStats() {
        assertQuery("TS foo", unresolvedTSRelation("foo"));
        assertQuery("TS foo,bar", unresolvedTSRelation("foo,bar"));
        assertQuery("TS foo*,bar", unresolvedTSRelation("foo*,bar"));
        assertQuery("TS foo-*,bar", unresolvedTSRelation("foo-*,bar"));
        assertQuery("TS foo-*,bar+*", unresolvedTSRelation("foo-*,bar+*"));
    }

    public void testMetricsIdentifiers() {
        Map<String, String> patterns = Map.ofEntries(
            Map.entry("ts foo,test-*", "foo,test-*"),
            Map.entry("ts 123-test@foo_bar+baz1", "123-test@foo_bar+baz1"),
            Map.entry("ts foo,   test,xyz", "foo,test,xyz"),
            Map.entry("ts <logstash-{now/M{yyyy.MM}}>", "<logstash-{now/M{yyyy.MM}}>")
        );
        for (Map.Entry<String, String> e : patterns.entrySet()) {
            assertQuery(e.getKey(), unresolvedTSRelation(e.getValue()));
        }
    }

    public void testSimpleMetricsWithStats() {
        assertQuery(
            "TS foo | STATS load=avg(cpu) BY ts",
            new TimeSeriesAggregate(
                EMPTY,
                unresolvedTSRelation("foo"),
                List.of(attribute("ts")),
                List.of(new Alias(EMPTY, "load", new UnresolvedFunction(EMPTY, "avg", List.of(attribute("cpu")))), attribute("ts")),
                null,
                new UnresolvedTimestamp(new Source(Location.EMPTY, "STATS load=avg(cpu) BY ts")),
                TimeSeriesAggregate.Origin.TS_COMMAND,
                false
            )
        );
        assertQuery(
            "TS foo,bar | STATS load=avg(cpu) BY ts",
            new TimeSeriesAggregate(
                EMPTY,
                unresolvedTSRelation("foo,bar"),
                List.of(attribute("ts")),
                List.of(new Alias(EMPTY, "load", new UnresolvedFunction(EMPTY, "avg", List.of(attribute("cpu")))), attribute("ts")),
                null,
                new UnresolvedTimestamp(new Source(Location.EMPTY, "STATS load=avg(cpu) BY ts")),
                TimeSeriesAggregate.Origin.TS_COMMAND,
                false
            )
        );
        assertQuery(
            "TS foo,bar | STATS load=avg(cpu),max(rate(requests)) BY ts",
            new TimeSeriesAggregate(
                EMPTY,
                unresolvedTSRelation("foo,bar"),
                List.of(attribute("ts")),
                List.of(
                    new Alias(EMPTY, "load", new UnresolvedFunction(EMPTY, "avg", List.of(attribute("cpu")))),
                    new Alias(
                        EMPTY,
                        "max(rate(requests))",
                        new UnresolvedFunction(EMPTY, "max", List.of(new UnresolvedFunction(EMPTY, "rate", List.of(attribute("requests")))))
                    ),
                    attribute("ts")
                ),
                null,
                new UnresolvedTimestamp(new Source(Location.EMPTY, "STATS load=avg(cpu),max(rate(requests)) BY ts")),
                TimeSeriesAggregate.Origin.TS_COMMAND,
                false
            )
        );
        assertQuery(
            "TS foo* | STATS count(errors)",
            new TimeSeriesAggregate(
                EMPTY,
                unresolvedTSRelation("foo*"),
                List.of(),
                List.of(new Alias(EMPTY, "count(errors)", new UnresolvedFunction(EMPTY, "count", List.of(attribute("errors"))))),
                null,
                new UnresolvedTimestamp(new Source(Location.EMPTY, "STATS count(errors)")),
                TimeSeriesAggregate.Origin.TS_COMMAND,
                false
            )
        );
        assertQuery(
            "TS foo* | STATS a(b)",
            new TimeSeriesAggregate(
                EMPTY,
                unresolvedTSRelation("foo*"),
                List.of(),
                List.of(new Alias(EMPTY, "a(b)", new UnresolvedFunction(EMPTY, "a", List.of(attribute("b"))))),
                null,
                new UnresolvedTimestamp(new Source(Location.EMPTY, "STATS a(b)")),
                TimeSeriesAggregate.Origin.TS_COMMAND,
                false
            )
        );
        assertQuery(
            "TS foo* | STATS a(b)",
            new TimeSeriesAggregate(
                EMPTY,
                unresolvedTSRelation("foo*"),
                List.of(),
                List.of(new Alias(EMPTY, "a(b)", new UnresolvedFunction(EMPTY, "a", List.of(attribute("b"))))),
                null,
                new UnresolvedTimestamp(new Source(Location.EMPTY, "STATS a(b)")),
                TimeSeriesAggregate.Origin.TS_COMMAND,
                false
            )
        );
        assertQuery(
            "TS foo* | STATS a1(b2)",
            new TimeSeriesAggregate(
                EMPTY,
                unresolvedTSRelation("foo*"),
                List.of(),
                List.of(new Alias(EMPTY, "a1(b2)", new UnresolvedFunction(EMPTY, "a1", List.of(attribute("b2"))))),
                null,
                new UnresolvedTimestamp(new Source(Location.EMPTY, "STATS a1(b2)")),
                TimeSeriesAggregate.Origin.TS_COMMAND,
                false
            )
        );
        assertQuery(
            "TS foo*,bar* | STATS b = min(a) by c, d.e",
            new TimeSeriesAggregate(
                EMPTY,
                unresolvedTSRelation("foo*,bar*"),
                List.of(attribute("c"), attribute("d.e")),
                List.of(
                    new Alias(EMPTY, "b", new UnresolvedFunction(EMPTY, "min", List.of(attribute("a")))),
                    attribute("c"),
                    attribute("d.e")
                ),
                null,
                new UnresolvedTimestamp(new Source(Location.EMPTY, "STATS b = min(a) by c, d.e")),
                TimeSeriesAggregate.Origin.TS_COMMAND,
                false
            )
        );
    }

    public void testInvalidAlias() {
        expectError("row Å = 1", "line 1:5: token recognition error at: 'Å'");
        expectError("from test | eval Å = 1", "line 1:18: token recognition error at: 'Å'");
        expectError("from test | where Å == 1", "line 1:19: token recognition error at: 'Å'");
        expectError("from test | keep Å", "line 1:18: token recognition error at: 'Å'");
        expectError("from test | drop Å", "line 1:18: token recognition error at: 'Å'");
        expectError("from test | sort Å", "line 1:18: token recognition error at: 'Å'");
        expectError("from test | rename Å as A", "line 1:20: token recognition error at: 'Å'");
        expectError("from test | rename A as Å", "line 1:25: token recognition error at: 'Å'");
        expectError("from test | rename Å as Å", "line 1:20: token recognition error at: 'Å'");
        expectError("from test | stats Å = count(*)", "line 1:19: token recognition error at: 'Å'");
        expectError("from test | stats count(Å)", "line 1:25: token recognition error at: 'Å'");
        expectError("from test | eval A = coalesce(Å, null)", "line 1:31: token recognition error at: 'Å'");
        expectError("from test | eval A = coalesce(\"Å\", Å)", "line 1:36: token recognition error at: 'Å'");
    }

    public void testInvalidRemoteClusterPattern() {
        expectError("from \"rem:ote\":index", "mismatched input ':' expecting {<EOF>, '|', ',', 'metadata'}");
    }

    private LogicalPlan unresolvedRelation(String index) {
        return new UnresolvedRelation(EMPTY, new IndexPattern(EMPTY, index), false, List.of(), IndexMode.STANDARD, null, "FROM");
    }

    private LogicalPlan unresolvedTSRelation(String index) {
        return new UnresolvedRelation(EMPTY, new IndexPattern(EMPTY, index), false, List.of(), IndexMode.TIME_SERIES, null, "TS");
    }

    public void testMetricWithGroupKeyAsAgg() {
        var queries = List.of("TS foo | STATS a BY a");
        for (String query : queries) {
            expectVerificationError(query, "grouping key [a] already specified in the STATS BY clause");
        }
    }

    public void testMatchOperatorConstantQueryString() {
        var plan = query("FROM test | WHERE field:\"value\"");
        var filter = as(plan, Filter.class);
        var match = (MatchOperator) filter.condition();
        var matchField = (UnresolvedAttribute) match.field();
        assertThat(matchField.name(), equalTo("field"));
        assertThat(match.query().fold(FoldContext.small()), equalTo(toBytesRef("value")));
    }

    public void testInvalidMatchOperator() {
        expectError("from test | WHERE field:", "line 1:25: mismatched input '<EOF>' expecting {QUOTED_STRING, ");
        expectError(
            "from test | WHERE field:CONCAT(\"hello\", \"world\")",
            "line 1:25: mismatched input 'CONCAT' expecting {QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, "
        );
        expectError(
            "from test | WHERE field:(true OR false)",
            "line 1:25: extraneous input '(' expecting {QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, "
        );
        expectError(
            "from test | WHERE field:another_field_or_value",
            "line 1:25: mismatched input 'another_field_or_value' expecting {QUOTED_STRING, INTEGER_LITERAL, DECIMAL_LITERAL, "
        );
        expectError("from test | WHERE field:2+3", "line 1:26: mismatched input '+'");
    }

    public void testMatchOperatorWithFunctionLhs() {
        var plan = query("FROM test | WHERE CONCAT(first_name, \" \", last_name):\"Anneke Preusig\"");
        var filter = as(plan, Filter.class);
        var match = (MatchOperator) filter.condition();
        var concat = (UnresolvedFunction) match.field();
        assertThat(concat.name(), equalTo("CONCAT"));
        assertThat(concat.children().size(), equalTo(3));
        assertThat(match.query().fold(FoldContext.small()), equalTo(toBytesRef("Anneke Preusig")));
    }

    public void testMatchOperatorWithNestedFunctionLhs() {
        var plan = query("FROM test | WHERE TO_UPPER(CONCAT(first_name, \" \", last_name)):\"ANNEKE PREUSIG\"");
        var filter = as(plan, Filter.class);
        var match = (MatchOperator) filter.condition();
        var toUpper = (UnresolvedFunction) match.field();
        assertThat(toUpper.name(), equalTo("TO_UPPER"));
        var concat = (UnresolvedFunction) toUpper.children().get(0);
        assertThat(concat.name(), equalTo("CONCAT"));
    }

    public void testMatchFunctionFieldCasting() {
        var plan = query("FROM test | WHERE match(field::int, \"value\")");
        var filter = as(plan, Filter.class);
        var function = (UnresolvedFunction) filter.condition();
        var toInteger = (ToInteger) function.children().get(0);
        var matchField = (UnresolvedAttribute) toInteger.field();
        assertThat(matchField.name(), equalTo("field"));
        assertThat(function.children().get(1).fold(FoldContext.small()), equalTo(toBytesRef("value")));
    }

    public void testMatchOperatorFieldCasting() {
        var plan = query("FROM test | WHERE field::int : \"value\"");
        var filter = as(plan, Filter.class);
        var match = (MatchOperator) filter.condition();
        var toInteger = (ToInteger) match.field();
        var matchField = (UnresolvedAttribute) toInteger.field();
        assertThat(matchField.name(), equalTo("field"));
        assertThat(match.query().fold(FoldContext.small()), equalTo(toBytesRef("value")));
    }

    public void testFailingMetadataWithSquareBrackets() {
        expectError("FROM test [METADATA _index] | STATS count(*)", "line 1:11: token recognition error at: '['");
    }

    public void testFunctionNamedParameterInMap() {
        // functions can be scalar, grouping and aggregation
        // functions can be in eval/where/stats/sort/dissect/grok commands, commands in snapshot are not covered
        // positive
        // In eval and where clause as function named parameters
        LinkedHashMap<String, Object> expectedMap1 = new LinkedHashMap<>(4);
        expectedMap1.put("option1", "string");
        expectedMap1.put("option2", 1);
        expectedMap1.put("option3", List.of(2.0, 3.0, 4.0));
        expectedMap1.put("option4", List.of(true, false));
        LinkedHashMap<String, Object> expectedMap2 = new LinkedHashMap<>(4);
        expectedMap2.put("option1", List.of("string1", "string2"));
        expectedMap2.put("option2", List.of(1, 2, 3));
        expectedMap2.put("option3", 2.0);
        expectedMap2.put("option4", true);
        LinkedHashMap<String, Object> expectedMap3 = new LinkedHashMap<>(4);
        expectedMap3.put("option1", "string");
        expectedMap3.put("option2", 2.0);
        expectedMap3.put("option3", List.of(1, 2, 3));
        expectedMap3.put("option4", List.of(true, false));

        assertEqualsIgnoringIds(
            new Filter(
                EMPTY,
                new Eval(
                    EMPTY,
                    relation("test"),
                    List.of(
                        new Alias(
                            EMPTY,
                            "x",
                            function("fn1", List.of(attribute("f1"), Literal.keyword(EMPTY, "testString"), mapExpression(expectedMap1)))
                        )
                    )
                ),
                new Equals(
                    EMPTY,
                    attribute("y"),
                    function("fn2", List.of(Literal.keyword(EMPTY, "testString"), mapExpression(expectedMap2)))
                )
            ),
            query("""
                from test
                | eval x = fn1(f1, "testString", {"option1":"string","option2":1,"option3":[2.0,3.0,4.0],"option4":[true,false]})
                | where y == fn2("testString", {"option1":["string1","string2"],"option2":[1,2,3],"option3":2.0,"option4":true})
                """)
        );

        // In stats, by and sort as function named parameters
        assertEqualsIgnoringIds(
            new OrderBy(
                EMPTY,
                new Aggregate(
                    EMPTY,
                    relation("test"),
                    List.of(
                        new Alias(
                            EMPTY,
                            "fn2(f3, {\"option1\":[\"string1\",\"string2\"],\"option2\":[1,2,3],\"option3\":2.0,\"option4\":true})",
                            function("fn2", List.of(attribute("f3"), mapExpression(expectedMap2)))
                        )
                    ),
                    List.of(
                        new Alias(EMPTY, "x", function("fn1", List.of(attribute("f1"), attribute("f2"), mapExpression(expectedMap1)))),
                        attribute("fn2(f3, {\"option1\":[\"string1\",\"string2\"],\"option2\":[1,2,3],\"option3\":2.0,\"option4\":true})")
                    )
                ),
                List.of(
                    new Order(
                        EMPTY,
                        function("fn3", List.of(attribute("f4"), mapExpression(expectedMap3))),
                        Order.OrderDirection.ASC,
                        Order.NullsPosition.LAST
                    )
                )
            ),
            query("""
                from test
                | stats x = fn1(f1, f2, {"option1":"string","option2":1,"option3":[2.0,3.0,4.0],"option4":[true,false]})
                  by fn2(f3, {"option1":["string1","string2"],"option2":[1,2,3],"option3":2.0,"option4":true})
                | sort fn3(f4, {"option1":"string","option2":2.0,"option3":[1,2,3],"option4":[true,false]})
                """)
        );

        // In dissect and grok as function named parameter
        LogicalPlan plan = query("""
            from test
            | dissect fn1(f1, f2, {"option1":"string", "option2":1,"option3":[2.0,3.0,4.0],"option4":[true,false]}) "%{bar}"
            | grok fn2(f3, {"option1":["string1","string2"],"option2":[1,2,3],"option3":2.0,"option4":true}) "%{WORD:foo}"
            """);
        Grok grok = as(plan, Grok.class);
        assertEqualsIgnoringIds(function("fn2", List.of(attribute("f3"), mapExpression(expectedMap2))), grok.input());
        assertEquals("%{WORD:foo}", grok.parser().pattern());
        assertEqualsIgnoringIds(List.of(referenceAttribute("foo", KEYWORD)), grok.extractedFields());
        Dissect dissect = as(grok.child(), Dissect.class);
        assertEqualsIgnoringIds(function("fn1", List.of(attribute("f1"), attribute("f2"), mapExpression(expectedMap1))), dissect.input());
        assertEquals("%{bar}", dissect.parser().pattern());
        assertEquals("", dissect.parser().appendSeparator());
        assertEqualsIgnoringIds(List.of(referenceAttribute("bar", KEYWORD)), dissect.extractedFields());
        UnresolvedRelation ur = as(dissect.child(), UnresolvedRelation.class);
        assertEqualsIgnoringIds(ur, relation("test"));
    }

    public void testFunctionNamedParameterInMapWithNamedParameters() {
        // map entry values provided in named parameter, arrays are not supported by named parameters yet
        LinkedHashMap<String, Object> expectedMap1 = new LinkedHashMap<>(4);
        expectedMap1.put("option1", "string");
        expectedMap1.put("option2", 1);
        expectedMap1.put("option3", List.of(2.0, 3.0, 4.0));
        expectedMap1.put("option4", List.of(true, false));
        LinkedHashMap<String, Object> expectedMap2 = new LinkedHashMap<>(4);
        expectedMap2.put("option1", List.of("string1", "string2"));
        expectedMap2.put("option2", List.of(1, 2, 3));
        expectedMap2.put("option3", 2.0);
        expectedMap2.put("option4", true);
        LinkedHashMap<String, Object> expectedMap3 = new LinkedHashMap<>(4);
        expectedMap3.put("option1", "string");
        expectedMap3.put("option2", 2.0);
        expectedMap3.put("option3", List.of(1, 2, 3));
        expectedMap3.put("option4", List.of(true, false));
        assertEqualsIgnoringIds(
            new Filter(
                EMPTY,
                new Eval(
                    EMPTY,
                    relation("test"),
                    List.of(
                        new Alias(
                            EMPTY,
                            "x",
                            function("fn1", List.of(attribute("f1"), Literal.keyword(EMPTY, "testString"), mapExpression(expectedMap1)))
                        )
                    )
                ),
                new Equals(
                    EMPTY,
                    attribute("y"),
                    function("fn2", List.of(Literal.keyword(EMPTY, "testString"), mapExpression(expectedMap2)))
                )
            ),
            query(
                """
                    from test
                    | eval x = ?fn1(?n1, ?n2, {"option1":?n3,"option2":?n4,"option3":[2.0,3.0,4.0],"option4":[true,false]})
                    | where y == ?fn2(?n2, {"option1":["string1","string2"],"option2":[1,2,3],"option3":?n5,"option4":?n6})
                    """,
                new QueryParams(
                    List.of(
                        paramAsIdentifier("fn1", "fn1"),
                        paramAsIdentifier("fn2", "fn2"),
                        paramAsIdentifier("n1", "f1"),
                        paramAsConstant("n2", "testString"),
                        paramAsConstant("n3", "string"),
                        paramAsConstant("n4", 1),
                        paramAsConstant("n5", 2.0),
                        paramAsConstant("n6", true)
                    )
                )
            )
        );

        assertEqualsIgnoringIds(
            new OrderBy(
                EMPTY,
                new Aggregate(
                    EMPTY,
                    relation("test"),
                    List.of(
                        new Alias(
                            EMPTY,
                            "?fn2(?n7, {\"option1\":[\"string1\",\"string2\"],\"option2\":[1,2,3],\"option3\":?n5,\"option4\":?n6})",
                            function("fn2", List.of(attribute("f3"), mapExpression(expectedMap2)))
                        )
                    ),
                    List.of(
                        new Alias(EMPTY, "x", function("fn1", List.of(attribute("f1"), attribute("f2"), mapExpression(expectedMap1)))),
                        attribute("?fn2(?n7, {\"option1\":[\"string1\",\"string2\"],\"option2\":[1,2,3],\"option3\":?n5,\"option4\":?n6})")
                    )
                ),
                List.of(
                    new Order(
                        EMPTY,
                        function("fn3", List.of(attribute("f4"), mapExpression(expectedMap3))),
                        Order.OrderDirection.ASC,
                        Order.NullsPosition.LAST
                    )
                )
            ),
            query(
                """
                    from test
                    | stats x = ?fn1(?n1, ?n2, {"option1":?n3,"option2":?n4,"option3":[2.0,3.0,4.0],"option4":[true,false]})
                      by ?fn2(?n7, {"option1":["string1","string2"],"option2":[1,2,3],"option3":?n5,"option4":?n6})
                    | sort ?fn3(?n8, {"option1":?n3,"option2":?n5,"option3":[1,2,3],"option4":[true,false]})
                    """,
                new QueryParams(
                    List.of(
                        paramAsIdentifier("fn1", "fn1"),
                        paramAsIdentifier("fn2", "fn2"),
                        paramAsIdentifier("fn3", "fn3"),
                        paramAsIdentifier("n1", "f1"),
                        paramAsIdentifier("n2", "f2"),
                        paramAsConstant("n3", "string"),
                        paramAsConstant("n4", 1),
                        paramAsConstant("n5", 2.0),
                        paramAsConstant("n6", true),
                        paramAsIdentifier("n7", "f3"),
                        paramAsIdentifier("n8", "f4")
                    )
                )
            )
        );

        LogicalPlan plan = query(
            """
                from test
                | dissect ?fn1(?n1, ?n2, {"option1":?n3,"option2":?n4,"option3":[2.0,3.0,4.0],"option4":[true,false]}) "%{bar}"
                | grok ?fn2(?n7, {"option1":["string1","string2"],"option2":[1,2,3],"option3":?n5,"option4":?n6}) "%{WORD:foo}"
                """,
            new QueryParams(
                List.of(
                    paramAsIdentifier("fn1", "fn1"),
                    paramAsIdentifier("fn2", "fn2"),
                    paramAsIdentifier("n1", "f1"),
                    paramAsIdentifier("n2", "f2"),
                    paramAsConstant("n3", "string"),
                    paramAsConstant("n4", 1),
                    paramAsConstant("n5", 2.0),
                    paramAsConstant("n6", true),
                    paramAsIdentifier("n7", "f3")
                )
            )
        );
        Grok grok = as(plan, Grok.class);
        assertEqualsIgnoringIds(function("fn2", List.of(attribute("f3"), mapExpression(expectedMap2))), grok.input());
        assertEquals("%{WORD:foo}", grok.parser().pattern());
        assertEqualsIgnoringIds(List.of(referenceAttribute("foo", KEYWORD)), grok.extractedFields());
        Dissect dissect = as(grok.child(), Dissect.class);
        assertEqualsIgnoringIds(function("fn1", List.of(attribute("f1"), attribute("f2"), mapExpression(expectedMap1))), dissect.input());
        assertEquals("%{bar}", dissect.parser().pattern());
        assertEquals("", dissect.parser().appendSeparator());
        assertEqualsIgnoringIds(List.of(referenceAttribute("bar", KEYWORD)), dissect.extractedFields());
        UnresolvedRelation ur = as(dissect.child(), UnresolvedRelation.class);
        assertEqualsIgnoringIds(ur, relation("test"));
    }

    public void testFunctionNamedParameterWithCaseSensitiveKeys() {
        LinkedHashMap<String, Object> expectedMap1 = new LinkedHashMap<>(3);
        expectedMap1.put("option", "string");
        expectedMap1.put("Option", 1);
        expectedMap1.put("oPtion", List.of(2.0, 3.0, 4.0));
        LinkedHashMap<String, Object> expectedMap2 = new LinkedHashMap<>(3);
        expectedMap2.put("option", List.of("string1", "string2"));
        expectedMap2.put("Option", List.of(1, 2, 3));
        expectedMap2.put("oPtion", 2.0);

        assertEqualsIgnoringIds(
            new Filter(
                EMPTY,
                new Eval(
                    EMPTY,
                    relation("test"),
                    List.of(
                        new Alias(
                            EMPTY,
                            "x",
                            function("fn1", List.of(attribute("f1"), Literal.keyword(EMPTY, "testString"), mapExpression(expectedMap1)))
                        )
                    )
                ),
                new Equals(
                    EMPTY,
                    attribute("y"),
                    function("fn2", List.of(Literal.keyword(EMPTY, "testString"), mapExpression(expectedMap2)))
                )
            ),
            query("""
                from test
                | eval x = fn1(f1, "testString", {"option":"string","Option":1,"oPtion":[2.0,3.0,4.0]})
                | where y == fn2("testString", {"option":["string1","string2"],"Option":[1,2,3],"oPtion":2.0})
                """)
        );
    }

    public void testMultipleFunctionNamedParametersNotAllowed() {
        Map<String, String> commands = Map.ofEntries(
            Map.entry("eval x = {}", "41"),
            Map.entry("where {}", "38"),
            Map.entry("stats {}", "38"),
            Map.entry("stats agg() by {}", "47"),
            Map.entry("sort {}", "37"),
            Map.entry("dissect {} \"%{bar}\"", "40"),
            Map.entry("grok {} \"%{WORD:foo}\"", "37")
        );

        for (Map.Entry<String, String> command : commands.entrySet()) {
            String cmd = command.getKey();
            String error = command.getValue();
            String errorMessage = cmd.startsWith("dissect") || cmd.startsWith("grok")
                ? "mismatched input ',' expecting ')'"
                : "no viable alternative at input 'fn(f1,";
            expectError(
                LoggerMessageFormat.format(null, "from test | " + cmd, "fn(f1, {\"option\":1}, {\"option\":2})"),
                LoggerMessageFormat.format(null, "line 1:{}: {}", error, errorMessage)
            );
        }
    }

    public void testFunctionNamedParameterNotConstant() {
        Map<String, String[]> commands = Map.ofEntries(
            Map.entry("eval x = {}", new String[] { "31", "35" }),
            Map.entry("where {}", new String[] { "28", "32" }),
            Map.entry("stats {}", new String[] { "28", "32" }),
            Map.entry("stats agg() by {}", new String[] { "37", "41" }),
            Map.entry("sort {}", new String[] { "27", "31" }),
            Map.entry("dissect {} \"%{bar}\"", new String[] { "30", "34" }),
            Map.entry("grok {} \"%{WORD:foo}\"", new String[] { "27", "31" })
        );

        for (Map.Entry<String, String[]> command : commands.entrySet()) {
            String cmd = command.getKey();
            String error1 = command.getValue()[0];
            String error2 = command.getValue()[1];
            String errorMessage1 = cmd.startsWith("dissect") || cmd.startsWith("grok")
                ? "mismatched input '1' expecting {QUOTED_STRING"
                : "no viable alternative at input 'fn(f1, { 1'";
            String errorMessage2 = cmd.startsWith("dissect") || cmd.startsWith("grok")
                ? "mismatched input 'string' expecting {QUOTED_STRING"
                : "no viable alternative at input 'fn(f1, {";
            expectError(
                LoggerMessageFormat.format(null, "from test | " + cmd, "fn(f1, { 1:\"string\" })"),
                LoggerMessageFormat.format(null, "line 1:{}: {}", error1, errorMessage1)
            );
            expectError(
                LoggerMessageFormat.format(null, "from test | " + cmd, "fn(f1, { \"1\":string })"),
                LoggerMessageFormat.format(null, "line 1:{}: {}", error2, errorMessage2)
            );
        }
    }

    public void testNamedFunctionNamedParametersEmptyMap() {
        Map<String, String> commands = Map.ofEntries(
            Map.entry("eval x = {}", "30"),
            Map.entry("where {}", "27"),
            Map.entry("stats {}", "27"),
            Map.entry("stats agg() by {}", "36"),
            Map.entry("sort {}", "26"),
            Map.entry("dissect {} \"%{bar}\"", "29"),
            Map.entry("grok {} \"%{WORD:foo}\"", "26")
        );

        for (Map.Entry<String, String> command : commands.entrySet()) {
            String cmd = command.getKey();
            String error = command.getValue();

            query(LoggerMessageFormat.format(null, "from test | " + cmd, "fn(f1, {})"));
        }
    }

    public void testNamedFunctionNamedParametersMapWithNULL() {
        Map<String, String> commands = Map.ofEntries(
            Map.entry("eval x = {}", "29"),
            Map.entry("where {}", "26"),
            Map.entry("stats {}", "26"),
            Map.entry("stats agg() by {}", "35"),
            Map.entry("sort {}", "25"),
            Map.entry("dissect {} \"%{bar}\"", "28"),
            Map.entry("grok {} \"%{WORD:foo}\"", "25")
        );

        for (Map.Entry<String, String> command : commands.entrySet()) {
            String cmd = command.getKey();
            query(LoggerMessageFormat.format(null, "from test | " + cmd, "fn(f1, {\"option\":null})"));
        }
    }

    public void testNamedFunctionNamedParametersMapWithEmptyKey() {
        Map<String, String> commands = Map.ofEntries(
            Map.entry("eval x = {}", "29"),
            Map.entry("where {}", "26"),
            Map.entry("stats {}", "26"),
            Map.entry("stats agg() by {}", "35"),
            Map.entry("sort {}", "25"),
            Map.entry("dissect {} \"%{bar}\"", "28"),
            Map.entry("grok {} \"%{WORD:foo}\"", "25")
        );

        for (Map.Entry<String, String> command : commands.entrySet()) {
            String cmd = command.getKey();
            String error = command.getValue();
            expectError(
                LoggerMessageFormat.format(null, "from test | " + cmd, "fn(f1, {\"\":1})"),
                LoggerMessageFormat.format(null, "line 1:{}: {}", error, "Invalid named parameter [\"\":1], empty key is not supported")
            );
            expectError(
                LoggerMessageFormat.format(null, "from test | " + cmd, "fn(f1, {\"  \":1})"),
                LoggerMessageFormat.format(null, "line 1:{}: {}", error, "Invalid named parameter [\"  \":1], empty key is not supported")
            );
        }
    }

    public void testNamedFunctionNamedParametersMapWithDuplicatedKey() {
        Map<String, String> commands = Map.ofEntries(
            Map.entry("eval x = {}", "29"),
            Map.entry("where {}", "26"),
            Map.entry("stats {}", "26"),
            Map.entry("stats agg() by {}", "35"),
            Map.entry("sort {}", "25"),
            Map.entry("dissect {} \"%{bar}\"", "28"),
            Map.entry("grok {} \"%{WORD:foo}\"", "25")
        );

        for (Map.Entry<String, String> command : commands.entrySet()) {
            String cmd = command.getKey();
            String error = command.getValue();
            expectError(
                LoggerMessageFormat.format(null, "from test | " + cmd, "fn(f1, {\"dup\":1,\"dup\":2})"),
                LoggerMessageFormat.format(
                    null,
                    "line 1:{}: {}",
                    error,
                    "Duplicated named parameters with the same name [dup] is not supported"
                )
            );
        }
    }

    public void testNamedFunctionNamedParametersInInvalidPositions() {
        // negative, named arguments are not supported outside of a functionExpression where booleanExpression or indexPattern is supported
        String map = "{\"option1\":\"string\", \"option2\":1}";

        Map<String, String> commands = Map.ofEntries(
            Map.entry("from {}", "line 1:7: mismatched input '\"option1\"' expecting {<EOF>, '|', '::', ',', 'metadata'}"),
            Map.entry("row x = {}", "line 1:9: extraneous input '{' expecting {QUOTED_STRING, INTEGER_LITERAL"),
            Map.entry("eval x = {}", "line 1:22: extraneous input '{' expecting {QUOTED_STRING, INTEGER_LITERAL"),
            Map.entry("where x > {}", "line 1:23: no viable alternative at input 'x > {'"),
            Map.entry("stats agg() by {}", "line 1:28: extraneous input '{' expecting {QUOTED_STRING, INTEGER_LITERAL"),
            Map.entry("sort {}", "line 1:18: extraneous input '{' expecting {QUOTED_STRING, INTEGER_LITERAL"),
            Map.entry("keep {}", "line 1:18: token recognition error at: '{'"),
            Map.entry("drop {}", "line 1:18: token recognition error at: '{'"),
            Map.entry("rename a as {}", "line 1:25: token recognition error at: '{'"),
            Map.entry("mv_expand {}", "line 1:23: token recognition error at: '{'"),
            Map.entry("limit {}", "line 1:19: extraneous input '{' expecting {QUOTED_STRING"),
            Map.entry("enrich idx2 on f1 with f2 = {}", "line 1:41: token recognition error at: '{'"),
            Map.entry("dissect {} \"%{bar}\"", "line 1:21: extraneous input '{' expecting {QUOTED_STRING, INTEGER_LITERAL"),
            Map.entry("grok {} \"%{WORD:foo}\"", "line 1:18: extraneous input '{' expecting {QUOTED_STRING, INTEGER_LITERAL")
        );

        for (Map.Entry<String, String> command : commands.entrySet()) {
            String cmd = command.getKey();
            String errorMessage = command.getValue();
            String from = cmd.startsWith("row") || cmd.startsWith("from") ? "" : "from test | ";
            expectError(LoggerMessageFormat.format(null, from + cmd, map), errorMessage);
        }
    }

    public void testNamedFunctionNamedParametersWithUnsupportedNamedParameterTypes() {
        Map<String, String> commands = Map.ofEntries(
            Map.entry("eval x = {}", "29"),
            Map.entry("where {}", "26"),
            Map.entry("stats {}", "26"),
            Map.entry("stats agg() by {}", "35"),
            Map.entry("sort {}", "25"),
            Map.entry("dissect {} \"%{bar}\"", "28"),
            Map.entry("grok {} \"%{WORD:foo}\"", "25")
        );

        for (Map.Entry<String, String> command : commands.entrySet()) {
            String cmd = command.getKey();
            String error = command.getValue();
            expectError(
                LoggerMessageFormat.format(null, "from test | " + cmd, "fn(f1, {\"option1\":?n1})"),
                List.of(paramAsIdentifier("n1", "v1")),
                LoggerMessageFormat.format(
                    null,
                    "line 1:{}: {}",
                    error,
                    "Invalid named parameter [\"option1\":?n1], only constant value is supported"
                )
            );
            expectError(
                LoggerMessageFormat.format(null, "from test | " + cmd, "fn(f1, {\"option1\":?n1})"),
                List.of(paramAsPattern("n1", "v1")),
                LoggerMessageFormat.format(
                    null,
                    "line 1:{}: {}",
                    error,
                    "Invalid named parameter [\"option1\":?n1], only constant value is supported"
                )
            );
        }
    }

    public void testValidFromPattern() {
        var basePattern = randomIndexPatterns();

        var plan = query("FROM " + basePattern);

        assertThat(as(plan, UnresolvedRelation.class).indexPattern().indexPattern(), equalTo(unquoteIndexPattern(basePattern)));
    }

    public void testInvalidFromPatterns() {
        var sourceCommands = new String[] { "FROM", "TS" };
        var indexIsBlank = "Blank index specified in index pattern";
        var remoteIsEmpty = "remote part is empty";
        var invalidDoubleColonUsage = "invalid usage of :: separator";

        expectError(randomFrom(sourceCommands) + " \"\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \" \"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \",,,\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \",,, \"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \", , ,,\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \",,,\",*", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"*,\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"*,,,\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"index1,,,,\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"index1,index2,,\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"index1,<-+^,index2\",*", "must not contain the following characters");
        expectError(randomFrom(sourceCommands) + " \"\",*", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"*: ,*,\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"*: ,*,\",validIndexName", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"\", \" \", \"  \",validIndexName", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"index1\", \"index2\", \"  ,index3,index4\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"index1,index2,,index3\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"index1,index2,  ,index3\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"*, \"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"*\", \"\"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"*\", \" \"", indexIsBlank);
        expectError(randomFrom(sourceCommands) + " \"*\", \":index1\"", remoteIsEmpty);
        expectError(randomFrom(sourceCommands) + " \"index1,*,:index2\"", remoteIsEmpty);
        expectError(randomFrom(sourceCommands) + " \"*\", \"::data\"", remoteIsEmpty);
        expectError(randomFrom(sourceCommands) + " \"*\", \"::failures\"", remoteIsEmpty);
        expectError(randomFrom(sourceCommands) + " \"*,index1::\"", invalidDoubleColonUsage);
        expectError(randomFrom(sourceCommands) + " \"*\", index1, index2, \"index3:: \"", invalidDoubleColonUsage);
        expectError(randomFrom(sourceCommands) + " \"*,index1::*\"", invalidDoubleColonUsage);
    }

    public void testInvalidPatternsWithIntermittentQuotes() {
        // There are 3 ways of crafting invalid index patterns that conforms to the grammar defined through ANTLR.
        // 1. Not quoting the pattern,
        // 2. Quoting individual patterns ("index1", "index2", ...), and,
        // 3. Clubbing all the patterns into a single quoted string ("index1,index2,...).
        //
        // Note that in these tests, we unquote a pattern and then quote it immediately.
        // This is because when randomly generating an index pattern, it may look like: "foo"::data.
        // To convert it into a quoted string like "foo::data", we need to unquote and then re-quote it.

        // Prohibited char in a quoted cross cluster index pattern should result in an error.
        {
            var randomIndex = randomIndexPattern();
            // Select an invalid char to sneak in.
            // Note: some chars like '|' and '"' are excluded to generate a proper invalid name.
            Character[] invalidChars = { ' ', '/', '<', '>', '?' };
            var randomInvalidChar = randomFrom(invalidChars);

            // Construct the new invalid index pattern.
            var invalidIndexName = "foo" + randomInvalidChar + "bar";
            var remoteIndexWithInvalidChar = quote(randomIdentifier() + ":" + invalidIndexName);
            var query = "FROM " + randomIndex + "," + remoteIndexWithInvalidChar;
            expectError(
                query,
                "Invalid index name ["
                    + invalidIndexName
                    + "], must not contain the following characters [' ','\"',',','/','<','>','?','\\','|']"
            );
        }

        // Colon outside a quoted string should result in an ANTLR error: a comma is expected.
        {
            var randomIndex = randomIndexPattern();

            // In the form of: "*|cluster alias:random string".
            var malformedClusterAlias = quote((randomBoolean() ? "*" : randomIdentifier()) + ":" + randomIdentifier());

            // We do not generate a cross cluster pattern or else we'd be getting a different error (which is tested in
            // the next test).
            var remoteIndex = quote(unquoteIndexPattern(randomIndexPattern(without(CROSS_CLUSTER))));
            // Format: FROM <some index>, "<cluster alias: random string>":<remote index>
            var query = "FROM " + randomIndex + "," + malformedClusterAlias + ":" + remoteIndex;
            expectError(query, " mismatched input ':'");
        }

        // If an explicit cluster string is present, then we expect an unquoted string next.
        {
            var randomIndex = randomIndexPattern();
            var remoteClusterAlias = randomBoolean() ? "*" : randomIdentifier();
            // In the form of: random string:random string.
            var malformedRemoteIndex = quote(unquoteIndexPattern(randomIndexPattern(CROSS_CLUSTER)));
            // Format: FROM <some index>, <cluster alias>:"random string:random string"
            var query = "FROM " + randomIndex + "," + remoteClusterAlias + ":" + malformedRemoteIndex;
            // Since "random string:random string" is partially quoted, expect a ANTLR's parse error.
            expectError(query, "expecting UNQUOTED_SOURCE");
        }

        if (EsqlCapabilities.Cap.INDEX_COMPONENT_SELECTORS.isEnabled()) {
            // If a stream in on a remote and the cluster alias and index pattern are separately quoted, we should
            // still be able to validate it.
            // Note: invalid selector syntax is covered in a different test.
            {
                var fromPattern = randomIndexPattern();
                var malformedIndexSelectorPattern = quote(randomIdentifier())
                    + ":"
                    + quote(unquoteIndexPattern(randomIndexPattern(INDEX_SELECTOR, without(CROSS_CLUSTER))));
                // Format: FROM <some index>, "<cluster alias>":"<some index>::<data|failures>"
                var query = "FROM " + fromPattern + "," + malformedIndexSelectorPattern;
                // Everything after "<cluster alias>" is extraneous input and hence ANTLR's error.
                expectError(query, "mismatched input ':'");
            }
        }
    }

    public void testFillNullAllFields() {
        LogicalPlan plan = processingCommand("fillnull DEFAULT ON *");
        assertEquals(FillNull.class, plan.getClass());
        FillNull fillNull = (FillNull) plan;
        assertNull(fillNull.fillValue());
        assertTrue(fillNull.targetFields().isEmpty());
    }

    public void testFillNullWithValue() {
        LogicalPlan plan = processingCommand("fillnull 0 ON *");
        assertEquals(FillNull.class, plan.getClass());
        FillNull fillNull = (FillNull) plan;
        assertNotNull(fillNull.fillValue());
        assertThat(fillNull.fillValue(), instanceOf(Literal.class));
        assertEquals(0, ((Literal) fillNull.fillValue()).value());
        assertTrue(fillNull.targetFields().isEmpty());
    }

    public void testFillNullNamedFields() {
        LogicalPlan plan = processingCommand("fillnull DEFAULT ON a, b");
        assertEquals(FillNull.class, plan.getClass());
        FillNull fillNull = (FillNull) plan;
        assertNull(fillNull.fillValue());
        assertEquals(2, fillNull.targetFields().size());
        assertThat(fillNull.targetFields().get(0), equalToIgnoringIds(attribute("a")));
        assertThat(fillNull.targetFields().get(1), equalToIgnoringIds(attribute("b")));
    }

    public void testFillNullWithValueAndFields() {
        LogicalPlan plan = processingCommand("fillnull \"N/A\" ON status, category");
        assertEquals(FillNull.class, plan.getClass());
        FillNull fillNull = (FillNull) plan;
        assertThat(fillNull.fillValue(), instanceOf(Literal.class));
        Literal lit = (Literal) fillNull.fillValue();
        assertEquals(toBytesRef("N/A"), lit.value());
        assertEquals(KEYWORD, lit.dataType());
        assertEquals(2, fillNull.targetFields().size());
        assertThat(fillNull.targetFields().get(0), equalToIgnoringIds(attribute("status")));
        assertThat(fillNull.targetFields().get(1), equalToIgnoringIds(attribute("category")));
    }

    public void testFillNullWithNullValue() {
        LogicalPlan plan = processingCommand("fillnull null ON a");
        assertEquals(FillNull.class, plan.getClass());
        FillNull fillNull = (FillNull) plan;
        assertThat(fillNull.fillValue(), instanceOf(Literal.class));
        Literal lit = (Literal) fillNull.fillValue();
        assertNull(lit.value());
        assertEquals(DataType.NULL, lit.dataType());
        assertEquals(1, fillNull.targetFields().size());
        assertThat(fillNull.targetFields().get(0), equalToIgnoringIds(attribute("a")));
    }

    public void testFillNullWithDecimalValue() {
        LogicalPlan plan = processingCommand("fillnull 1.5 ON a");
        assertEquals(FillNull.class, plan.getClass());
        FillNull fillNull = (FillNull) plan;
        assertThat(fillNull.fillValue(), instanceOf(Literal.class));
        Literal lit = (Literal) fillNull.fillValue();
        assertEquals(1.5, lit.value());
        assertEquals(DataType.DOUBLE, lit.dataType());
        assertEquals(1, fillNull.targetFields().size());
        assertThat(fillNull.targetFields().get(0), equalToIgnoringIds(attribute("a")));
    }

    public void testFillNullWithBooleanValue() {
        for (boolean expected : new boolean[] { true, false }) {
            LogicalPlan plan = processingCommand("fillnull " + expected + " ON a");
            assertEquals(FillNull.class, plan.getClass());
            FillNull fillNull = (FillNull) plan;
            assertThat(fillNull.fillValue(), instanceOf(Literal.class));
            Literal lit = (Literal) fillNull.fillValue();
            assertEquals(expected, lit.value());
            assertEquals(DataType.BOOLEAN, lit.dataType());
            assertEquals(1, fillNull.targetFields().size());
            assertThat(fillNull.targetFields().get(0), equalToIgnoringIds(attribute("a")));
        }
    }

    public void testFillNullWithPositionalParameter() {
        LogicalPlan plan = query("row a = 1 | fillnull ? ON a", new QueryParams(List.of(paramAsConstant(null, "missing"))));
        FillNull fillNull = as(plan, FillNull.class);
        Literal lit = as(fillNull.fillValue(), Literal.class);
        assertEquals(toBytesRef("missing"), lit.value());
        assertEquals(KEYWORD, lit.dataType());
        assertEquals(1, fillNull.targetFields().size());
        assertThat(fillNull.targetFields().get(0), equalToIgnoringIds(attribute("a")));
    }

    public void testFillNullWithNamedParameter() {
        LogicalPlan plan = query("row a = 1 | fillnull ?fill ON a", new QueryParams(List.of(paramAsConstant("fill", 42))));
        FillNull fillNull = as(plan, FillNull.class);
        Literal lit = as(fillNull.fillValue(), Literal.class);
        assertEquals(42, lit.value());
        assertEquals(DataType.INTEGER, lit.dataType());
        assertEquals(1, fillNull.targetFields().size());
        assertThat(fillNull.targetFields().get(0), equalToIgnoringIds(attribute("a")));
    }

    public void testFillNullWithNullParameterFails() {
        String error = "] is null, cannot be used as a FILLNULL value; use FILLNULL NULL to leave nulls unchanged";
        List<QueryParam> nullNamed = List.of(paramAsConstant("fill", null));
        List<QueryParam> nullUnnamed = List.of(paramAsConstant(null, null));
        expectError("row a = 1 | fillnull ?fill ON a", nullNamed, "line 1:22: Query parameter [?fill" + error);
        expectError("row a = 1 | fillnull ?1 ON a", nullUnnamed, "line 1:22: Query parameter [?1" + error);
        expectError("row a = 1 | fillnull ? ON a", nullUnnamed, "line 1:22: Query parameter [?" + error);
        expectError("from test | where x > 0 | fillnull ?fill ON a, b", nullNamed, "line 1:36: Query parameter [?fill" + error);
    }

    public void testFillNullWithUnknownParameterIsNotReportedAsNull() {
        ParsingException e = expectThrows(
            ParsingException.class,
            () -> query("row a = 1 | fillnull ?fill ON a", new QueryParams(List.of(paramAsConstant("fil", 0))))
        );
        assertThat(e.getMessage(), containsString("line 1:22: Unknown query parameter [fill]"));
        assertThat(e.getMessage(), not(containsString("is null")));
    }

    public void testFillNullExplicitDefaultKeyword() {
        FillNull fillNull = as(processingCommand("fillnull DEFAULT ON a"), FillNull.class);
        assertNull(fillNull.fillValue());
        assertEquals(1, fillNull.targetFields().size());
        assertThat(fillNull.targetFields().get(0), equalToIgnoringIds(attribute("a")));
    }

    public void testFillNullWildcardPatternTarget() {
        FillNull fillNull = as(processingCommand("fillnull 0 ON a*"), FillNull.class);
        assertThat(fillNull.fillValue(), instanceOf(Literal.class));
        assertEquals(0, ((Literal) fillNull.fillValue()).value());
        assertEquals(1, fillNull.targetFields().size());
        assertThat(fillNull.targetFields().get(0), instanceOf(UnresolvedNamePattern.class));
    }

    public void testFillNullStarMixedWithNamesIsAllColumns() {
        // `*` co-listed with names/patterns selects every column regardless of position, but the co-listed names are
        // retained so the analyzer still resolves them and reports a typo like any other command would.
        for (String targets : new String[] { "*, first_name", "first_name, *", "*, a*", "a, *, b*" }) {
            FillNull fillNull = as(processingCommand("fillnull 0 ON " + targets), FillNull.class);
            assertThat(fillNull.fillValue(), instanceOf(Literal.class));
            assertTrue("expected the all-columns form for [" + targets + "]", fillNull.allColumns());
        }
        // The co-listed names survive for resolution; only the star is dropped.
        assertEquals(1, as(processingCommand("fillnull 0 ON *, first_name"), FillNull.class).targetFields().size());
        assertEquals(2, as(processingCommand("fillnull 0 ON a, *, b*"), FillNull.class).targetFields().size());
        // A plain `ON *` has no targets at all.
        FillNull star = as(processingCommand("fillnull 0 ON *"), FillNull.class);
        assertTrue(star.allColumns());
        assertTrue(star.targetFields().isEmpty());
        // Without a star the form is the strict one.
        assertFalse(as(processingCommand("fillnull 0 ON first_name"), FillNull.class).allColumns());
        // The same applies to the DEFAULT value form (null fill value).
        FillNull withDefault = as(processingCommand("fillnull DEFAULT ON *, first_name"), FillNull.class);
        assertNull(withDefault.fillValue());
        assertTrue(withDefault.allColumns());
        assertEquals(1, withDefault.targetFields().size());
    }

    public void testFillNullMissingOnFails() {
        expectThrows(ParsingException.class, () -> processingCommand("fillnull 0 a"));
    }

    public void testFillNullMissingValueFails() {
        expectThrows(ParsingException.class, () -> processingCommand("fillnull ON a"));
    }

    public void testFillNullMissingFieldsFails() {
        expectThrows(ParsingException.class, () -> processingCommand("fillnull 0"));
    }

    /**
     * The other FILLNULL tests use the build's default parser, which has the dev version on in a snapshot build, so they would still
     * pass if the lexer or parser gated FILLNULL behind the dev version again. This one pins the release behaviour.
     */
    public void testFillNullParsedInProductionBuild() {
        EsqlParser prodParser = new EsqlParser(new EsqlConfig(false, TEST_FUNCTION_REGISTRY));

        FillNull fillNull = as(prodParser.parseQuery("row a = 1 | fillnull 0 ON a"), FillNull.class);
        assertThat(((Literal) fillNull.fillValue()).value(), equalTo(0));
        assertThat(fillNull.targetFields(), hasSize(1));
        assertThat(fillNull.targetFields().get(0), equalToIgnoringIds(attribute("a")));

        assertThat(prodParser.parseQuery("FROM foo* | FORK (WHERE a < 1) (FILLNULL DEFAULT ON *) | KEEP a"), instanceOf(Keep.class));
    }

    public void testValidFork() {
        var plan = query("""
            FROM foo*
            | FORK ( WHERE a:"baz" | LIMIT 11 )
                   ( WHERE b:"bar" | SORT b )
                   ( WHERE c:"bat" )
                   ( SORT c )
                   ( LIMIT 5 )
                   ( DISSECT a "%{d} %{e} %{f}" | STATS x = MIN(a), y = MAX(b) WHERE d > 1000 | EVAL xyz = "abc")
            """);
        var fork = as(plan, Fork.class);
        var subPlans = fork.children();

        // first subplan
        var eval = as(subPlans.get(0), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", literalString("fork1"))));
        var limit = as(eval.child(), Limit.class);
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(11));
        var filter = as(limit.child(), Filter.class);
        var match = (MatchOperator) filter.condition();
        var matchField = (UnresolvedAttribute) match.field();
        assertThat(matchField.name(), equalTo("a"));
        assertThat(match.query().fold(FoldContext.small()), equalTo(toBytesRef("baz")));

        // second subplan
        eval = as(subPlans.get(1), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", literalString("fork2"))));
        var orderBy = as(eval.child(), OrderBy.class);
        assertThat(orderBy.order().size(), equalTo(1));
        Order order = orderBy.order().get(0);
        assertThat(order.child(), instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) order.child()).name(), equalTo("b"));
        filter = as(orderBy.child(), Filter.class);
        match = (MatchOperator) filter.condition();
        matchField = (UnresolvedAttribute) match.field();
        assertThat(matchField.name(), equalTo("b"));
        assertThat(match.query().fold(FoldContext.small()), equalTo(toBytesRef("bar")));

        // third subplan
        eval = as(subPlans.get(2), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", literalString("fork3"))));
        filter = as(eval.child(), Filter.class);
        match = (MatchOperator) filter.condition();
        matchField = (UnresolvedAttribute) match.field();
        assertThat(matchField.name(), equalTo("c"));
        assertThat(match.query().fold(FoldContext.small()), equalTo(toBytesRef("bat")));

        // fourth subplan
        eval = as(subPlans.get(3), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", literalString("fork4"))));
        orderBy = as(eval.child(), OrderBy.class);
        assertThat(orderBy.order().size(), equalTo(1));
        order = orderBy.order().get(0);
        assertThat(order.child(), instanceOf(UnresolvedAttribute.class));
        assertThat(((UnresolvedAttribute) order.child()).name(), equalTo("c"));

        // fifth subplan
        eval = as(subPlans.get(4), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", literalString("fork5"))));
        limit = as(eval.child(), Limit.class);
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(((Literal) limit.limit()).value(), equalTo(5));

        // sixth subplan
        eval = as(subPlans.get(5), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", literalString("fork6"))));
        eval = as(eval.child(), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("xyz", literalString("abc"))));

        Aggregate aggregate = as(eval.child(), Aggregate.class);
        assertThat(aggregate.aggregates().size(), equalTo(2));
        var alias = as(aggregate.aggregates().get(0), Alias.class);
        assertThat(alias.name(), equalTo("x"));
        assertThat(as(alias.child(), UnresolvedFunction.class).name(), equalTo("MIN"));

        alias = as(aggregate.aggregates().get(1), Alias.class);
        assertThat(alias.name(), equalTo("y"));
        var filteredExp = as(alias.child(), FilteredExpression.class);
        assertThat(as(filteredExp.delegate(), UnresolvedFunction.class).name(), equalTo("MAX"));
        var greaterThan = as(filteredExp.filter(), GreaterThan.class);
        assertThat(as(greaterThan.left(), UnresolvedAttribute.class).name(), equalTo("d"));
        assertThat(as(greaterThan.right(), Literal.class).value(), equalTo(1000));

        var dissect = as(aggregate.child(), Dissect.class);
        assertThat(as(dissect.input(), UnresolvedAttribute.class).name(), equalTo("a"));
        assertThat(dissect.parser().pattern(), equalTo("%{d} %{e} %{f}"));
    }

    public void testForkAllReleasedCommands() {
        var query = """
            FROM foo*
            | FORK
               ( SORT c )
               ( LIMIT 5 )
               ( DISSECT a "%{d} %{e} %{f}" )
               ( GROK a "%{WORD:foo}" )
               ( STATS x = MIN(a), y = MAX(b) WHERE d > 1000 )
               ( EVAL xyz = ( (a/b) * (b/a)) )
               ( WHERE a < 1 )
               ( KEEP a )
            | KEEP a
            """;

        var plan = query(query);
        assertThat(plan, instanceOf(Keep.class));

        query = """
            FROM foo*
            | FORK
               ( RENAME a as c )
               ( MV_EXPAND a )
               ( CHANGE_POINT a on b )
               ( LOOKUP JOIN idx2 ON f1 )
               ( ENRICH idx2 on f1 with f2 = f3 )
               ( COMPLETION a=b WITH { "inference_id": "c" } )
            | KEEP a
            """;

        plan = query(query);
        assertThat(plan, instanceOf(Keep.class));
    }

    public void testForkAllCommands() {
        assumeTrue("requires snapshot build", Build.current().isSnapshot());

        var query = """
            FROM foo*
            | FORK
               ( SORT c )
               ( LIMIT 5 )
               ( DISSECT a "%{d} %{e} %{f}" )
               ( GROK a "%{WORD:foo}" )
               ( STATS x = MIN(a), y = MAX(b) WHERE d > 1000 )
               ( EVAL xyz = ( (a/b) * (b/a)) )
               ( WHERE a < 1 )
               ( KEEP a )

            | KEEP a
            """;
        var plan = query(query);
        assertThat(plan, instanceOf(Keep.class));

        query = """
            FROM foo*
            | FORK
               ( RENAME a as c )
               ( MV_EXPAND a )
               ( CHANGE_POINT a on b )
               ( LOOKUP JOIN idx2 ON f1 | LOOKUP JOIN idx3 ON f1 > f3)
               ( ENRICH idx2 on f1 with f2 = f3 )
               ( COMPLETION a=b WITH { "inference_id": "c" } )
               ( SAMPLE 0.99 )
            | KEEP a
            """;
        plan = query(query);
        assertThat(plan, instanceOf(Keep.class));

        query = """
            FROM foo*
            | FORK
               ( INLINE STATS x = MIN(a), y = MAX(b) WHERE d > 1000 )
               ( LOOKUP_🐔 a on b )
            | KEEP a
            """;
        plan = query(query);
        assertThat(plan, instanceOf(Keep.class));
    }

    /**
     * The single-FORK rule is applied while the parse tree is visited, so that a second FORK on one pipeline never reaches view
     * resolution or analysis, where it would multiply the plan below it by its branch count first. Every subquery, whether in FROM,
     * in an IN condition or in a LET named subquery, is a FORK scope of its own; FORK branches share the scope of their pipeline.
     */
    public void testSecondForkOnOnePipelineRejectedWhileParsing() {
        String error = "Only a single FORK command is supported, but found multiple";
        expectVerificationError(
            "FROM a | FORK (WHERE x > 0) (WHERE x < 0) | FORK (WHERE y > 0) (WHERE y < 0)",
            "Found 1 problem\nline 1:45: " + error
        );
        expectVerificationError("FROM a | FORK (FORK (WHERE x > 0) (WHERE x < 0)) (WHERE y > 0)", "line 1:16: " + error);
        expectVerificationError(
            "FROM a | WHERE x IN (FROM b | FORK (WHERE x > 0) (WHERE x < 0) | FORK (WHERE y > 0) (WHERE y < 0))",
            error
        );
        expectVerificationError(
            "FROM a | WHERE (x, y) IN (FROM b | FORK (WHERE x > 0) (WHERE x < 0) | FORK (WHERE y > 0) (WHERE y < 0))",
            error
        );
        expectVerificationError("FROM a | WHERE x IN (FROM b | FORK (FORK (WHERE x > 0) (WHERE x < 0)) (WHERE y > 0))", error);
        expectVerificationError("FROM (FROM a | FORK (FORK (WHERE x > 0) (WHERE x < 0)) (WHERE y > 0)) | WHERE x > 0", error);
        expectVerificationError("FROM a" + " | FORK (WHERE x > 0) (WHERE x < 0)".repeat(60), error);

        query("FROM (FROM a | FORK (WHERE x > 0) (WHERE x < 0)) | FORK (WHERE y > 0) (WHERE y < 0)");
        query("FROM (FROM a | FORK (WHERE x > 0) (WHERE x < 0)), (FROM b) | FORK (WHERE y > 0) (WHERE y < 0)");
        query("FROM (FROM a | FORK (WHERE x > 0) (WHERE x < 0)), (FROM b | FORK (WHERE x > 1) (WHERE x < 1))");
        query("""
            FROM (FROM (FROM a | FORK (WHERE x > 0) (WHERE x < 0)), (FROM c) | FORK (WHERE y > 0) (WHERE y < 0)), (FROM d)
            | FORK (WHERE z > 0) (WHERE z < 0)
            """);
        query("FROM a | WHERE x IN (FROM b | FORK (WHERE x > 0) (WHERE x < 0)) | FORK (WHERE y > 0) (WHERE y < 0)");
        query("FROM a | FORK (WHERE x IN (FROM b | FORK (WHERE x > 0) (WHERE x < 0))) (WHERE y > 0)");
    }

    private static final String MAX_BRANCH_COUNT_ERROR = "exceeding the limit of 128";

    /** {@code depth} FORKs, one per line, each over a UNION ALL of the previous one and another index: 2^(depth + 2) - 2 leaves. */
    private static String nestedForks(int depth) {
        String query = "FROM a | FORK (WHERE x > 0) (WHERE x < 0)";
        for (int i = 0; i < depth; i++) {
            query = "FROM (\n" + query + "\n), b | FORK (WHERE x > 0) (WHERE x < 0)";
        }
        return query;
    }

    /**
     * FORKs nested through UNION ALL subqueries double the leaf branches at every level, and every walk after the parser pays once per
     * leaf. The parser applies a fixed query-wide branch ceiling to each FORK it builds, so a 40-deep nesting, 2^42 leaves, is rejected at
     * the sixth FORK before any command on top of it is applied. The configured {@code max_branch_count} is enforced after parsing.
     */
    public void testNestedForksPastTheBranchCountRejectedWhileParsing() {
        for (String suffix : new String[] { "", "\n| STATS COUNT(*)", "\n| WHERE x IN (FROM c)" }) {
            expectVerificationError(nestedForks(10) + suffix, MAX_BRANCH_COUNT_ERROR);
        }
        expectVerificationError(nestedForks(6), MAX_BRANCH_COUNT_ERROR);
        expectVerificationError("FROM a | WHERE x IN (" + nestedForks(40) + ")", MAX_BRANCH_COUNT_ERROR);
        assumeTrue("Requires EXPLAIN capability", EsqlCapabilities.Cap.EXPLAIN.isEnabled());
        expectVerificationError("EXPLAIN (" + nestedForks(40) + ")", MAX_BRANCH_COUNT_ERROR);
    }

    /** The limit is on leaf branches, not on plan nodes: a long pipeline with one FORK stays at two leaves. */
    public void testForksWithinTheBranchCountParse() {
        assertThat(query("FROM a" + " | EVAL x = 1".repeat(400) + " | FORK (WHERE x > 0) (WHERE x < 0)"), instanceOf(Fork.class));
        assertThat(query(nestedForks(2)), instanceOf(Fork.class));
        assertThat(query(nestedForks(5)), instanceOf(Fork.class));
    }

    public void testSecondForkOnOnePipelineInExplainRejectedWhileParsing() {
        assumeTrue("Requires EXPLAIN capability", EsqlCapabilities.Cap.EXPLAIN.isEnabled());
        String error = "Only a single FORK command is supported, but found multiple";
        expectVerificationError("EXPLAIN (FROM a | FORK (WHERE x > 0) (WHERE x < 0) | FORK (WHERE y > 0) (WHERE y < 0))", error);
        assertThat(query("EXPLAIN (FROM a | FORK (WHERE x > 0) (WHERE x < 0))"), instanceOf(Explain.class));
    }

    public void testForkWithBareFillNull() {
        assertThat(query("FROM foo* | FORK (WHERE a < 1) (WHERE a < 1 | FILLNULL DEFAULT ON *) | KEEP a"), instanceOf(Keep.class));
        assertThat(query("FROM foo* | FORK (SORT a) (FILLNULL DEFAULT ON *) | KEEP a"), instanceOf(Keep.class));
        assertThat(query("FROM foo* | FORK (WHERE a < 1 | FILLNULL 0 ON *) (FILLNULL DEFAULT ON a) | KEEP a"), instanceOf(Keep.class));
    }

    public void testForkBareArgumentRequiringCommandBeforeRp() {
        expectError("FROM foo* | FORK (MV_EXPAND) (WHERE true) | KEEP a", "input ')'");
        expectError("FROM foo* | FORK (LIMIT) (WHERE true) | KEEP a", "input ')'");
        expectError("FROM foo* | FORK (KEEP) (WHERE true) | KEEP a", "input ')'");
        expectError("FROM foo* | FORK (SORT) (WHERE true) | KEEP a", "input ')'");
        expectError("FROM foo* | FORK (DROP) (WHERE true) | KEEP a", "input ')'");
    }

    public void testUnknownCommandAdjacentToParen() {
        expectError("FROM foo* | foobar(x)", "mismatched input 'foobar'");
    }

    public void testInvalidFork() {
        expectError("""
            FROM foo* | FORK
            """, "line 2:1: mismatched input '<EOF>' expecting '('");
        expectError("""
            FROM foo* | FORK ()
            """, "line 1:19: mismatched input ')'");

        int maxBranches = QueryPragmas.MAX_BRANCH_COUNT_PER_MERGE_MAX;
        assertThat(query(forkWithBranches(maxBranches)), instanceOf(Fork.class));
        expectError(forkWithBranches(maxBranches + 1), "FORK supports up to " + maxBranches + " branches");

        expectError("FROM foo* | FORK ( x+1 ) ( WHERE y>2 )", "line 1:20: mismatched input 'x+1'");
        expectError("FROM foo* | FORK ( LIMIT 10 ) ( y+2 )", "line 1:33: mismatched input 'y+2'");
        expectError("FROM foo* | FORK (where true) ()", "line 1:32: mismatched input ')'");
        expectError("FROM foo* | FORK () (where true)", "line 1:19: mismatched input ')'");
    }

    private static String forkWithBranches(int n) {
        StringBuilder query = new StringBuilder("FROM foo* | FORK");
        for (int i = 0; i < n; i++) {
            query.append(" (WHERE true)");
        }
        return query.toString();
    }

    public void testFieldNamesAsCommands() throws Exception {
        String[] keywords = new String[] {
            "dissect",
            "drop",
            "enrich",
            "eval",
            "explain",
            "from",
            "grok",
            "keep",
            "limit",
            "mv_expand",
            "rename",
            "sort",
            "stats",
            "uri_parts",
            "registered_domain" };
        for (String keyword : keywords) {
            var plan = query("FROM test | STATS avg(" + keyword + ")");
            var aggregate = as(plan, Aggregate.class);
        }
    }

    // [ and ( are used to trigger a double mode causing their symbol name (instead of text) to be used in error reporting
    // this test checks that they are properly replaced in the error message
    public void testPreserveParentheses() {
        // test for (
        // With WHERE_IN_SUBQUERY enabled the parser has two IN alternatives (value list / subquery),
        // so error recovery emits a "no viable alternative" message instead of the single-alt one.
        expectError("row a = 1 not in", "line 1:17: no viable alternative at input '1 not in'");
        expectError("row a = 1 | where a not in", "line 1:27: no viable alternative at input 'a not in'");
        expectError("row a = 1 | where a not in [1", "line 1:28: no viable alternative at input 'a not in ['");
        expectError("row a = 1 | where a not in 123", "line 1:28: no viable alternative at input 'a not in 123'");
        expectError("row a = 1 | where a not in (1", "line 1:30: mismatched input '<EOF>' expecting {',', ')'}");
        // test for [
        if (EsqlCapabilities.Cap.EXPLAIN.isEnabled()) {
            expectError("explain", "line 1:8: mismatched input '<EOF>' expecting '('");
            expectError("explain ]", "line 1:9: token recognition error at: ']'");
            expectError("explain ( row x = 1", "line 1:20: missing ')' at '<EOF>'");
        }
    }

    public void testExplainErrors() {
        assumeTrue("Requires EXPLAIN capability", EsqlCapabilities.Cap.EXPLAIN.isEnabled());
        // TODO this one is incorrect
        expectError("explain ( from test ) | limit 1", "line 1:1: EXPLAIN does not support downstream commands");
        expectError(
            "explain (row x=\"Elastic\" | eval y=concat(x,to_upper(\"search\"))) | mv_expand y",
            "line 1:1: EXPLAIN does not support downstream commands"
        );
    }

    public void testRerankDefaultInferenceIdAndScoreAttribute() {
        var plan = processingCommand("RERANK \"statement text\" ON title");
        var rerank = as(plan, Rerank.class);

        assertThat(rerank.inferenceId(), equalTo(literalString(".rerank-v1-elasticsearch")));
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("_score")));
        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.rerankFields(), equalToIgnoringIds(List.of(alias("title", attribute("title")))));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankEmptyOptions() {
        var plan = processingCommand("RERANK \"statement text\" ON title WITH {}");
        var rerank = as(plan, Rerank.class);

        assertThat(rerank.inferenceId(), equalTo(literalString(".rerank-v1-elasticsearch")));
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("_score")));
        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.rerankFields(), equalToIgnoringIds(List.of(alias("title", attribute("title")))));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankInferenceId() {
        var plan = processingCommand("RERANK \"statement text\" ON title WITH { \"inference_id\" : \"inferenceId\" }");
        var rerank = as(plan, Rerank.class);

        assertThat(rerank.inferenceId(), equalTo(literalString("inferenceId")));
        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.rerankFields(), equalToIgnoringIds(List.of(alias("title", attribute("title")))));
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("_score")));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankScoreAttribute() {
        var plan = processingCommand("RERANK rerank_score=\"statement text\" ON title");
        var rerank = as(plan, Rerank.class);

        assertThat(rerank.inferenceId(), equalTo(literalString(".rerank-v1-elasticsearch")));
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("rerank_score")));
        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.rerankFields(), equalToIgnoringIds(List.of(alias("title", attribute("title")))));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankInferenceIdAnddScoreAttribute() {
        var plan = processingCommand("RERANK rerank_score=\"statement text\" ON title WITH { \"inference_id\" : \"inferenceId\" }");
        var rerank = as(plan, Rerank.class);

        assertThat(rerank.inferenceId(), equalTo(literalString("inferenceId")));
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("rerank_score")));
        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.rerankFields(), equalToIgnoringIds(List.of(alias("title", attribute("title")))));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankSingleField() {
        var plan = processingCommand("RERANK \"statement text\" ON title WITH { \"inference_id\" : \"inferenceID\" }");
        var rerank = as(plan, Rerank.class);

        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.inferenceId(), equalTo(literalString("inferenceID")));
        assertThat(rerank.rerankFields(), equalToIgnoringIds(List.of(alias("title", attribute("title")))));
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("_score")));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankMultipleFields() {
        var plan = processingCommand(
            "RERANK \"statement text\" ON title, description, authors_renamed=authors WITH { \"inference_id\" : \"inferenceID\" }"
        );
        var rerank = as(plan, Rerank.class);

        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.inferenceId(), equalTo(literalString("inferenceID")));
        assertThat(
            rerank.rerankFields(),
            equalToIgnoringIds(
                List.of(
                    alias("title", attribute("title")),
                    alias("description", attribute("description")),
                    alias("authors_renamed", attribute("authors"))
                )
            )
        );
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("_score")));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankComputedFields() {
        var plan = processingCommand("""
            RERANK "statement text" ON title, short_description = SUBSTRING(description, 0, 100) WITH { "inference_id": "inferenceID" }
            """);
        var rerank = as(plan, Rerank.class);

        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.inferenceId(), equalTo(literalString("inferenceID")));
        assertThat(
            rerank.rerankFields(),
            equalToIgnoringIds(
                List.of(
                    alias("title", attribute("title")),
                    alias("short_description", function("SUBSTRING", List.of(attribute("description"), integer(0), integer(100))))
                )
            )
        );
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("_score")));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankComputedFieldsWithoutName() {
        var plan = processingCommand("""
            RERANK "statement text" ON title, SUBSTRING(description, 0, 100), yearRenamed=year WITH { "inference_id": "inferenceID" }
            """);
        var rerank = as(plan, Rerank.class);

        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.inferenceId(), equalTo(literalString("inferenceID")));
        assertThat(
            rerank.rerankFields(),
            equalToIgnoringIds(
                List.of(
                    alias("title", attribute("title")),
                    alias(
                        "SUBSTRING(description, 0, 100)",
                        function("SUBSTRING", List.of(attribute("description"), integer(0), integer(100)))
                    ),
                    alias("yearRenamed", attribute("year"))
                )
            )
        );
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("_score")));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankWithPositionalParameters() {
        var queryParams = new QueryParams(List.of(paramAsConstant(null, "statement text"), paramAsConstant(null, "reranker")));
        var rerank = as(
            TEST_PARSER.parseQuery("row a = 1 | RERANK rerank_score = ? ON title WITH { \"inference_id\" : ? }", queryParams),
            Rerank.class
        );

        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.inferenceId(), equalTo(literalString("reranker")));
        assertThat(rerank.rerankFields(), equalToIgnoringIds(List.of(alias("title", attribute("title")))));
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("rerank_score")));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankWithNamedParameters() {
        var queryParams = new QueryParams(
            List.of(paramAsConstant("queryText", "statement text"), paramAsConstant("inferenceId", "reranker"))
        );
        var rerank = as(
            TEST_PARSER.parseQuery(
                "row a = 1 | RERANK rerank_score=?queryText ON title WITH { \"inference_id\": ?inferenceId }",
                queryParams
            ),
            Rerank.class
        );

        assertThat(rerank.queryText(), equalTo(literalString("statement text")));
        assertThat(rerank.inferenceId(), equalTo(literalString("reranker")));
        assertThat(rerank.rerankFields(), equalToIgnoringIds(List.of(alias("title", attribute("title")))));
        assertThat(rerank.scoreAttribute(), equalToIgnoringIds(attribute("rerank_score")));
        assertThat(rerank.rowLimit(), equalTo(integer(1_000)));
    }

    public void testRerankRowLimitOverride() {
        int customRowLimit = between(1, 10_000);
        Settings settings = Settings.builder().put(InferenceSettings.RERANK_ROW_LIMIT_SETTING.getKey(), customRowLimit).build();

        var plan = as(
            processingCommand("RERANK \"query text\" ON title WITH { \"inference_id\" : \"inferenceID\" }", new QueryParams(), settings),
            Rerank.class
        );

        assertThat(plan.rowLimit(), equalTo(Literal.integer(EMPTY, customRowLimit)));
    }

    public void testCompletionWithTaskSettings() {
        var plan = as(
            processingCommand(
                "COMPLETION prompt_field WITH { \"inference_id\" : \"inferenceID\", \"task_settings\": {\"temperature\": 0.5 } }"
            ),
            Completion.class
        );

        assertThat(plan.prompt(), equalToIgnoringIds(attribute("prompt_field")));
        assertThat(plan.inferenceId(), equalTo(literalString("inferenceID")));
        assertThat(plan.targetField(), equalToIgnoringIds(attribute("completion")));
        assertThat(plan.rowLimit(), equalTo(integer(100)));

        MapExpression taskSettings = plan.taskSettings();
        assertThat(taskSettings.get("temperature"), equalTo(Literal.fromDouble(null, 0.5)));
    }

    public void testCompletionWithEmptyTaskSettings() {
        var plan = as(
            processingCommand("COMPLETION prompt_field WITH { \"inference_id\" : \"inferenceID\", \"task_settings\": {} }"),
            Completion.class
        );

        assertThat(plan.prompt(), equalToIgnoringIds(attribute("prompt_field")));
        assertThat(plan.inferenceId(), equalTo(literalString("inferenceID")));
        assertThat(plan.taskSettings(), equalTo(new MapExpression(Source.EMPTY, List.of())));
    }

    public void testCompletionWithMultipleTaskSettings() {
        var plan = as(
            processingCommand(
                "COMPLETION prompt_field WITH { \"inference_id\" : \"inferenceID\", "
                    + "\"task_settings\": {\"foo\": \"bar\", \"baz\": \"qux\"} }"
            ),
            Completion.class
        );

        MapExpression taskSettings = plan.taskSettings();
        assertThat(taskSettings.get("foo"), equalTo(literalString("bar")));
        assertThat(taskSettings.get("baz"), equalTo(literalString("qux")));
    }

    public void testCompletionWithNestedTaskSettings() {
        var plan = as(
            processingCommand(
                "COMPLETION prompt_field WITH { \"inference_id\" : \"inferenceID\", "
                    + "\"task_settings\": {\"nested_map\": {\"foo\": \"bar\"}} }"
            ),
            Completion.class
        );

        MapExpression taskSettings = plan.taskSettings();
        MapExpression nestedMap = (MapExpression) taskSettings.get("nested_map");
        assertThat(nestedMap.get("foo"), equalTo(literalString("bar")));
    }

    public void testCompletionInvalidTaskSettingsType() {
        expectError(
            "FROM foo* | COMPLETION prompt WITH { \"inference_id\": \"inferenceId\", \"task_settings\": 3 }",
            "Option [task_settings] must be a map, found [3]"
        );
    }

    public void testCompletionTaskSettingsNotAMap() {
        expectError(
            "FROM foo* | COMPLETION prompt WITH { \"inference_id\": \"inferenceId\", \"task_settings\": \"not_a_valid_map\" }",
            "Option [task_settings] must be a map, found [\"not_a_valid_map\"]"
        );
    }

    public void testRerankCommandDisabled() {
        Settings settings = Settings.builder().put(InferenceSettings.RERANK_ENABLED_SETTING.getKey(), false).build();

        ParsingException pe = expectThrows(
            ParsingException.class,
            () -> processingCommand("RERANK \"query text\" ON title", new QueryParams(), settings)
        );
        assertThat(pe.getMessage(), containsString("RERANK command is disabled"));
    }

    public void testInvalidRerank() {
        expectError(
            "FROM foo* | RERANK \"query text\" ON title WITH { \"inference_id\": 3 }",
            "line 1:65: Option [inference_id] must be a valid string, found [3]"
        );
        expectError(
            "FROM foo* | RERANK \"query text\" ON title WITH { \"inference_id\": \"inferenceId\", \"unknown_option\": 3 }",
            "line 1:42: Invalid option [unknown_option] in RERANK, expected one of [[inference_id, timeout]]"
        );
        expectError("FROM foo* | RERANK ON title WITH inferenceId", "line 1:20: extraneous input 'ON' expecting {QUOTED_STRING");
        expectError("FROM foo* | RERANK \"query text\" WITH inferenceId", "line 1:33: mismatched input 'WITH' expecting 'on'");

        expectError(
            "FROM foo* | RERANK \"query text\" ON title WITH { \"inference_id\": { \"a\": 123 } }",
            "Option [inference_id] must be a valid string, found [{ \"a\": 123 }]"
        );
        expectError(
            "FROM foo* | RERANK \"query text\" ON title WITH { \"inference_id\": \"my_inference_id\", \"timeout\": \"a long one\" }",
            "Invalid timeout value [a long one] for option [timeout] in RERANK: [failed to parse setting [timeout]"
        );
    }

    public void testCompletionMissingOptions() {
        expectError("FROM foo* | COMPLETION targetField = prompt", "line 1:13: Missing mandatory option [inference_id] in COMPLETION");
    }

    public void testCompletionEmptyOptions() {
        expectError(
            "FROM foo* | COMPLETION targetField = prompt WITH { }",
            "line 1:13: Missing mandatory option [inference_id] in COMPLETION"
        );
    }

    public void testCompletionUsingFieldAsPrompt() {
        var plan = as(
            processingCommand("COMPLETION targetField=prompt_field WITH{ \"inference_id\" : \"inferenceID\" }"),
            Completion.class
        );

        assertThat(plan.prompt(), equalToIgnoringIds(attribute("prompt_field")));
        assertThat(plan.inferenceId(), equalTo(literalString("inferenceID")));
        assertThat(plan.targetField(), equalToIgnoringIds(attribute("targetField")));
        assertThat(plan.rowLimit(), equalTo(integer(100)));

    }

    public void testCompletionUsingFunctionAsPrompt() {
        var plan = as(
            processingCommand("COMPLETION targetField=CONCAT(fieldA, fieldB) WITH { \"inference_id\" : \"inferenceID\" }"),
            Completion.class
        );

        assertThat(plan.prompt(), equalToIgnoringIds(function("CONCAT", List.of(attribute("fieldA"), attribute("fieldB")))));
        assertThat(plan.inferenceId(), equalTo(literalString("inferenceID")));
        assertThat(plan.targetField(), equalToIgnoringIds(attribute("targetField")));
        assertThat(plan.rowLimit(), equalTo(integer(100)));
    }

    public void testCompletionDefaultFieldName() {
        var plan = as(processingCommand("COMPLETION prompt_field WITH{ \"inference_id\" : \"inferenceID\" }"), Completion.class);

        assertThat(plan.prompt(), equalToIgnoringIds(attribute("prompt_field")));
        assertThat(plan.inferenceId(), equalTo(literalString("inferenceID")));
        assertThat(plan.targetField(), equalToIgnoringIds(attribute("completion")));
        assertThat(plan.rowLimit(), equalTo(integer(100)));
    }

    public void testCompletionWithPositionalParameters() {
        var queryParams = new QueryParams(List.of(paramAsConstant(null, "inferenceId")));
        var plan = as(
            TEST_PARSER.parseQuery("row a = 1 | COMPLETION prompt_field WITH { \"inference_id\" : ? }", queryParams),
            Completion.class
        );

        assertThat(plan.prompt(), equalToIgnoringIds(attribute("prompt_field")));
        assertThat(plan.inferenceId(), equalTo(literalString("inferenceId")));
        assertThat(plan.targetField(), equalToIgnoringIds(attribute("completion")));
        assertThat(plan.rowLimit(), equalTo(integer(100)));
    }

    public void testCompletionWithNamedParameters() {
        var queryParams = new QueryParams(List.of(paramAsConstant("inferenceId", "myInference")));
        var plan = as(
            TEST_PARSER.parseQuery("row a = 1 | COMPLETION prompt_field WITH { \"inference_id\" : ?inferenceId }", queryParams),
            Completion.class
        );

        assertThat(plan.prompt(), equalToIgnoringIds(attribute("prompt_field")));
        assertThat(plan.inferenceId(), equalTo(literalString("myInference")));
        assertThat(plan.targetField(), equalToIgnoringIds(attribute("completion")));
        assertThat(plan.rowLimit(), equalTo(integer(100)));
    }

    public void testCompletionRowLimitOverride() {
        int customRowLimit = between(1, 10_000);
        Settings settings = Settings.builder().put(InferenceSettings.COMPLETION_ROW_LIMIT_SETTING.getKey(), customRowLimit).build();

        var plan = as(
            processingCommand("COMPLETION prompt_field WITH{ \"inference_id\" : \"inferenceID\" }", new QueryParams(), settings),
            Completion.class
        );

        assertThat(plan.rowLimit(), equalTo(Literal.integer(EMPTY, customRowLimit)));
    }

    public void testCompletionCommandDisabled() {
        Settings settings = Settings.builder().put(InferenceSettings.COMPLETION_ENABLED_SETTING.getKey(), false).build();

        ParsingException pe = expectThrows(
            ParsingException.class,
            () -> processingCommand("COMPLETION prompt_field WITH{ \"inference_id\" : \"inferenceID\" }", new QueryParams(), settings)
        );
        assertThat(pe.getMessage(), containsString("COMPLETION command is disabled"));
    }

    public void testInvalidCompletion() {
        expectError(
            "FROM foo* | COMPLETION prompt WITH { \"inference_id\": 3 }",
            "line 1:54: Option [inference_id] must be a valid string, found [3]"
        );
        expectError(
            "FROM foo* | COMPLETION prompt WITH { \"inference_id\": \"inferenceId\", \"unknown_option\": 3 }",
            "line 1:31: Invalid option [unknown_option] in COMPLETION, expected one of [[inference_id, task_settings, timeout]]"
        );

        expectError("FROM foo* | COMPLETION WITH inferenceId", "line 1:24: extraneous input 'WITH' expecting {");

        expectError("FROM foo* | COMPLETION completion=prompt WITH", "ine 1:46: mismatched input '<EOF>' expecting '{'");

        expectError(
            "FROM foo* | COMPLETION prompt WITH { \"inference_id\": { \"a\": 123 } }",
            "line 1:54: Option [inference_id] must be a valid string, found [{ \"a\": 123 }]"
        );
        expectError(
            "FROM foo* | COMPLETION prompt WITH { \"inference_id\": \"inferenceId\", \"timeout\": \"a long one\" }",
            "Invalid timeout value [a long one] for option [timeout] in COMPLETION: [failed to parse setting [timeout]"
        );
    }

    private static void assumeDenseVectorCommandEnabled() {
        assumeTrue("DENSE_VECTOR requires corresponding capability", EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND.isEnabled());
    }

    public void testDenseVectorSingleField() {
        assumeDenseVectorCommandEnabled();
        var plan = as(processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\"}"), DenseVector.class);
        assertThat(plan.fields(), equalToIgnoringIds(List.of(attribute("title"))));
        assertThat(plan.inferenceId(), equalTo(literalString("my-id")));
        assertThat(plan.rowLimit(), equalTo(integer(1000)));
    }

    public void testDenseVectorMultipleFields() {
        assumeDenseVectorCommandEnabled();
        var plan = as(processingCommand("DENSE_VECTOR title, author WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(plan.fields(), equalToIgnoringIds(List.of(attribute("title"), attribute("author"))));
        assertThat(plan.inferenceId(), equalTo(literalString("my-id")));
        assertThat(plan.rowLimit(), equalTo(integer(1000)));
    }

    public void testDenseVectorChainedClausesWithPerClauseEndpoints() {
        assumeDenseVectorCommandEnabled();
        // Each chained clause carries its own inference endpoint (per-field endpoints).
        var outer = as(
            processingCommand(
                "DENSE_VECTOR title WITH { \"inference_id\" : \"endpoint-a\" } "
                    + "| DENSE_VECTOR author WITH { \"inference_id\" : \"endpoint-b\" }"
            ),
            DenseVector.class
        );
        assertThat(outer.fields(), equalToIgnoringIds(List.of(attribute("author"))));
        assertThat(outer.inferenceId(), equalTo(literalString("endpoint-b")));

        var inner = as(outer.child(), DenseVector.class);
        assertThat(inner.fields(), equalToIgnoringIds(List.of(attribute("title"))));
        assertThat(inner.inferenceId(), equalTo(literalString("endpoint-a")));
    }

    public void testDenseVectorChainedClausesMixClusterDefaultAndExplicitEndpoint() {
        assumeDenseVectorCommandEnabled();
        // Endpoint resolution is per clause: the cluster default must land on the clause that omitted WITH and must not
        // overwrite the one that supplied an id.
        Settings settings = Settings.builder()
            .put(InferenceSettings.DENSE_VECTOR_DEFAULT_INFERENCE_ID_SETTING.getKey(), "cluster-default-id")
            .build();
        var outer = as(
            processingCommand(
                "DENSE_VECTOR title | DENSE_VECTOR author WITH { \"inference_id\" : \"endpoint-b\" }",
                new QueryParams(),
                settings
            ),
            DenseVector.class
        );
        assertThat(outer.fields(), equalToIgnoringIds(List.of(attribute("author"))));
        assertThat(outer.inferenceId(), equalTo(literalString("endpoint-b")));

        var inner = as(outer.child(), DenseVector.class);
        assertThat(inner.fields(), equalToIgnoringIds(List.of(attribute("title"))));
        assertThat(inner.inferenceId(), equalTo(literalString("cluster-default-id")));
    }

    public void testDenseVectorChainedClausesMixBuiltInDefaultAndExplicitEndpoint() {
        assumeDenseVectorCommandEnabled();
        // The same mix without a cluster default, and with the clause that omits WITH last rather than first, so the built-in
        // default has to land on the outer node.
        var outer = as(
            processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"endpoint-a\" } | DENSE_VECTOR author"),
            DenseVector.class
        );
        assertThat(outer.fields(), equalToIgnoringIds(List.of(attribute("author"))));
        assertThat(outer.inferenceId(), equalTo(literalString(".multilingual-e5-small-elasticsearch")));

        var inner = as(outer.child(), DenseVector.class);
        assertThat(inner.fields(), equalToIgnoringIds(List.of(attribute("title"))));
        assertThat(inner.inferenceId(), equalTo(literalString("endpoint-a")));
    }

    public void testDenseVectorQualifiedName() {
        assumeDenseVectorCommandEnabled();
        var plan = as(processingCommand("DENSE_VECTOR user.name WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(plan.fields(), equalToIgnoringIds(List.of(attribute("user.name"))));
    }

    public void testDenseVectorQuotedFieldName() {
        assumeDenseVectorCommandEnabled();
        var plan = as(processingCommand("DENSE_VECTOR `weird name` WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(plan.fields(), equalToIgnoringIds(List.of(attribute("weird name"))));
    }

    public void testDenseVectorWildcardNotSupported() {
        assumeDenseVectorCommandEnabled();
        // Wildcards are not supported: the field list is an explicit qualifiedNames list, so a pattern is a parse error.
        expectError("FROM books | DENSE_VECTOR titl* WITH { \"inference_id\" : \"my-id\" }", "mismatched input '*'");
        expectError("FROM books | DENSE_VECTOR * WITH { \"inference_id\" : \"my-id\" }", "mismatched input '*'");
    }

    public void testDenseVectorWithTimeout() {
        assumeDenseVectorCommandEnabled();
        var plan = as(
            processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\", \"timeout\" : \"30s\" }"),
            DenseVector.class
        );
        assertThat(plan.fields(), equalToIgnoringIds(List.of(attribute("title"))));
        assertThat(plan.inferenceId(), equalTo(literalString("my-id")));
        assertThat(plan.timeout(), equalTo(TimeValue.timeValueSeconds(30)));
    }

    public void testDenseVectorType() {
        assumeDenseVectorCommandEnabled();
        var text = as(
            processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\", \"type\" : \"text\" }"),
            DenseVector.class
        );
        assertThat(text.inputType(), equalTo(org.elasticsearch.inference.DataType.TEXT));

        var image = as(
            processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\", \"type\" : \"image\" }"),
            DenseVector.class
        );
        assertThat(image.inputType(), equalTo(org.elasticsearch.inference.DataType.IMAGE));
    }

    public void testDenseVectorTypeIsCaseInsensitive() {
        assumeDenseVectorCommandEnabled();
        for (String value : List.of("image", "IMAGE", "Image", "iMaGe")) {
            var plan = as(
                processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\", \"type\" : \"" + value + "\" }"),
                DenseVector.class
            );
            assertThat(plan.inputType(), equalTo(org.elasticsearch.inference.DataType.IMAGE));
        }
    }

    public void testDenseVectorDefaultType() {
        assumeDenseVectorCommandEnabled();
        var plan = as(processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(plan.inputType(), equalTo(org.elasticsearch.inference.DataType.TEXT));
    }

    /**
     * The fallback endpoints embed text, so an image input has nothing to fall back to and must name an endpoint.
     */
    public void testDenseVectorImageRequiresInferenceId() {
        assumeDenseVectorCommandEnabled();
        expectError(
            "FROM books | DENSE_VECTOR title WITH { \"type\" : \"image\" }",
            "Option [type] with value [image] in DENSE_VECTOR requires option [inference_id]"
        );
    }

    /**
     * A cluster-level default is an administrator naming an endpoint, so it satisfies an image input the same way {@code WITH}
     * does. Whether that endpoint is multimodal is checked during analysis.
     */
    public void testDenseVectorImageAcceptsClusterDefaultInferenceId() {
        assumeDenseVectorCommandEnabled();
        Settings settings = Settings.builder()
            .put(InferenceSettings.DENSE_VECTOR_DEFAULT_INFERENCE_ID_SETTING.getKey(), "cluster-default-id")
            .build();
        var plan = as(
            processingCommand("DENSE_VECTOR title WITH { \"type\" : \"image\" }", new QueryParams(), settings),
            DenseVector.class
        );
        assertThat(plan.inferenceId(), equalTo(literalString("cluster-default-id")));
        assertThat(plan.inputType(), equalTo(org.elasticsearch.inference.DataType.IMAGE));
    }

    public void testDenseVectorInvalidType() {
        assumeDenseVectorCommandEnabled();
        expectError(
            "FROM books | DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\", \"type\" : \"audio\" }",
            "Invalid value [audio] for option [type] in DENSE_VECTOR, expected one of [text, image]"
        );
        expectError(
            "FROM books | DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\", \"type\" : \"nonsense\" }",
            "Invalid value [nonsense] for option [type] in DENSE_VECTOR, expected one of [text, image]"
        );
    }

    public void testDenseVectorDefaultTimeout() {
        assumeDenseVectorCommandEnabled();
        // When no timeout option is given, the plan carries a null timeout; the inference layer then applies its
        // per-task default (30s for text_embedding).
        var plan = as(processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(plan.timeout(), nullValue());
    }

    public void testDenseVectorDefaultInferenceId() {
        assumeDenseVectorCommandEnabled();
        // No WITH: falls through to the built-in default endpoint.
        var plan = as(processingCommand("DENSE_VECTOR title"), DenseVector.class);
        assertThat(plan.inferenceId(), equalTo(literalString(".multilingual-e5-small-elasticsearch")));
        assertTrue(plan.inferenceIdIsFallback());
    }

    public void testDenseVectorEmptyOptionsUsesDefaultInferenceId() {
        assumeDenseVectorCommandEnabled();
        // Empty WITH: still falls through to the built-in default endpoint.
        var plan = as(processingCommand("DENSE_VECTOR title WITH { }"), DenseVector.class);
        assertThat(plan.inferenceId(), equalTo(literalString(".multilingual-e5-small-elasticsearch")));
        assertTrue(plan.inferenceIdIsFallback());
    }

    /**
     * Naming the built-in default endpoint explicitly yields the same {@code inferenceId} as omitting the option, so the id alone
     * cannot distinguish the two; only {@code inferenceIdIsFallback} does.
     */
    public void testDenseVectorExplicitBuiltInInferenceIdIsNotFallback() {
        assumeDenseVectorCommandEnabled();
        var plan = as(
            processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \".multilingual-e5-small-elasticsearch\" }"),
            DenseVector.class
        );
        assertThat(plan.inferenceId(), equalTo(literalString(".multilingual-e5-small-elasticsearch")));
        assertFalse(plan.inferenceIdIsFallback());
    }

    public void testDenseVectorClusterDefaultInferenceId() {
        assumeDenseVectorCommandEnabled();
        // Cluster-level default overrides the built-in default when no WITH id is given.
        Settings settings = Settings.builder()
            .put(InferenceSettings.DENSE_VECTOR_DEFAULT_INFERENCE_ID_SETTING.getKey(), "cluster-default-id")
            .build();
        var plan = as(processingCommand("DENSE_VECTOR title", new QueryParams(), settings), DenseVector.class);
        assertThat(plan.inferenceId(), equalTo(literalString("cluster-default-id")));
        assertFalse(plan.inferenceIdIsFallback());
    }

    /**
     * A cluster-level default that happens to name the built-in default endpoint is still an administrator's choice, not a
     * fallback.
     */
    public void testDenseVectorClusterDefaultNamingBuiltInIsNotFallback() {
        assumeDenseVectorCommandEnabled();
        Settings settings = Settings.builder()
            .put(InferenceSettings.DENSE_VECTOR_DEFAULT_INFERENCE_ID_SETTING.getKey(), ".multilingual-e5-small-elasticsearch")
            .build();
        var plan = as(processingCommand("DENSE_VECTOR title", new QueryParams(), settings), DenseVector.class);
        assertThat(plan.inferenceId(), equalTo(literalString(".multilingual-e5-small-elasticsearch")));
        assertFalse(plan.inferenceIdIsFallback());
    }

    public void testDenseVectorBlankClusterDefaultInferenceIdIsRejected() {
        assumeDenseVectorCommandEnabled();
        // A blank but non-empty value would otherwise be taken for an endpoint id and only surface as an unknown-endpoint
        // failure later on. Empty stays valid: it is the "not set" marker that falls through to the built-in default.
        Settings blank = Settings.builder().put(InferenceSettings.DENSE_VECTOR_DEFAULT_INFERENCE_ID_SETTING.getKey(), "   ").build();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> processingCommand("DENSE_VECTOR title", new QueryParams(), blank)
        );
        assertThat(e.getMessage(), containsString("[esql.command.dense_vector.default_inference_id] must not be blank"));

        Settings empty = Settings.builder().put(InferenceSettings.DENSE_VECTOR_DEFAULT_INFERENCE_ID_SETTING.getKey(), "").build();
        var plan = as(processingCommand("DENSE_VECTOR title", new QueryParams(), empty), DenseVector.class);
        assertThat(plan.inferenceId(), equalTo(literalString(".multilingual-e5-small-elasticsearch")));
    }

    public void testDenseVectorWithOptionOverridesClusterDefault() {
        assumeDenseVectorCommandEnabled();
        // WITH { inference_id } takes precedence over the cluster-level default.
        Settings settings = Settings.builder()
            .put(InferenceSettings.DENSE_VECTOR_DEFAULT_INFERENCE_ID_SETTING.getKey(), "cluster-default-id")
            .build();
        var plan = as(
            processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"with-id\" }", new QueryParams(), settings),
            DenseVector.class
        );
        assertThat(plan.inferenceId(), equalTo(literalString("with-id")));
        assertFalse(plan.inferenceIdIsFallback());
    }

    public void testDenseVectorRowLimitOverride() {
        assumeDenseVectorCommandEnabled();
        int customRowLimit = between(1, 10_000);
        Settings settings = Settings.builder().put(InferenceSettings.DENSE_VECTOR_ROW_LIMIT_SETTING.getKey(), customRowLimit).build();
        var plan = as(
            processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\" }", new QueryParams(), settings),
            DenseVector.class
        );
        assertThat(plan.rowLimit(), equalTo(integer(customRowLimit)));
    }

    public void testDenseVectorCommandDisabled() {
        assumeDenseVectorCommandEnabled();
        Settings settings = Settings.builder().put(InferenceSettings.DENSE_VECTOR_ENABLED_SETTING.getKey(), false).build();
        ParsingException pe = expectThrows(
            ParsingException.class,
            () -> processingCommand("DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\" }", new QueryParams(), settings)
        );
        assertThat(pe.getMessage(), containsString("DENSE_VECTOR command is disabled"));
    }

    public void testDenseVectorUnknownOption() {
        assumeDenseVectorCommandEnabled();
        expectError(
            "FROM foo* | DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\", \"foo\" : 3 }",
            "Invalid option [foo] in DENSE_VECTOR, expected one of [[inference_id, timeout, type]]"
        );
    }

    public void testDenseVectorInferenceIdNotString() {
        assumeDenseVectorCommandEnabled();
        expectError(
            "FROM foo* | DENSE_VECTOR title WITH { \"inference_id\" : 3 }",
            "Option [inference_id] must be a valid string, found [3]"
        );
    }

    public void testDenseVectorTimeoutNotString() {
        assumeDenseVectorCommandEnabled();
        expectError(
            "FROM foo* | DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\", \"timeout\" : 3 }",
            "Option [timeout] in DENSE_VECTOR must be a string literal (e.g. \"30s\"), found [3]"
        );
    }

    public void testDenseVectorInvalidTimeout() {
        assumeDenseVectorCommandEnabled();
        expectError(
            "FROM foo* | DENSE_VECTOR title WITH { \"inference_id\" : \"my-id\", \"timeout\" : \"a long one\" }",
            "Invalid timeout value [a long one] for option [timeout] in DENSE_VECTOR: [failed to parse setting [timeout]"
        );
    }

    public void testDenseVectorMissingFieldList() {
        assumeDenseVectorCommandEnabled();
        expectError("FROM foo* | DENSE_VECTOR WITH { \"inference_id\" : \"my-id\" }", "DENSE_VECTOR requires at least one input field");
        expectError("FROM foo* | DENSE_VECTOR", "DENSE_VECTOR requires at least one input field");
        expectError("FROM foo* | DENSE_VECTOR vec =", "DENSE_VECTOR requires at least one input field");
    }

    public void testDenseVectorWithPositionalParameters() {
        assumeDenseVectorCommandEnabled();
        var queryParams = new QueryParams(List.of(paramAsConstant(null, "my-id")));
        var plan = as(
            TEST_PARSER.parseQuery("row a = 1 | DENSE_VECTOR title WITH { \"inference_id\" : ? }", queryParams),
            DenseVector.class
        );
        assertThat(plan.fields(), equalToIgnoringIds(List.of(attribute("title"))));
        assertThat(plan.inferenceId(), equalTo(literalString("my-id")));
    }

    public void testDenseVectorWithNamedParameters() {
        assumeDenseVectorCommandEnabled();
        var queryParams = new QueryParams(List.of(paramAsConstant("inferenceId", "my-id")));
        var plan = as(
            TEST_PARSER.parseQuery("row a = 1 | DENSE_VECTOR title WITH { \"inference_id\" : ?inferenceId }", queryParams),
            DenseVector.class
        );
        assertThat(plan.fields(), equalToIgnoringIds(List.of(attribute("title"))));
        assertThat(plan.inferenceId(), equalTo(literalString("my-id")));
    }

    private static void assumeDenseVectorNamingEnabled() {
        assumeTrue("DENSE_VECTOR naming requires corresponding capability", EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND_V3.isEnabled());
    }

    public void testDenseVectorDefaultNaming() {
        assumeDenseVectorNamingEnabled();
        var plan = as(processingCommand("DENSE_VECTOR title, author WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(plan.naming(), equalTo(DenseVector.OutputNaming.DEFAULT));
        assertThat(plan.naming().nameFor(attribute("title")), equalTo("title_dense_vector"));
    }

    public void testDenseVectorExplicitOutputName() {
        assumeDenseVectorNamingEnabled();
        var plan = as(processingCommand("DENSE_VECTOR vec = title WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(plan.fields(), equalToIgnoringIds(List.of(attribute("title"))));
        assertThat(plan.naming(), equalTo(DenseVector.OutputNaming.explicit("vec")));
        assertThat(plan.naming().nameFor(attribute("title")), equalTo("vec"));
    }

    public void testDenseVectorSuffixOverMultipleFields() {
        assumeDenseVectorNamingEnabled();
        var plan = as(
            processingCommand("DENSE_VECTOR suffix = \"_dv\" ON title, author WITH { \"inference_id\" : \"my-id\" }"),
            DenseVector.class
        );
        assertThat(plan.fields(), equalToIgnoringIds(List.of(attribute("title"), attribute("author"))));
        assertThat(plan.naming(), equalTo(DenseVector.OutputNaming.suffixed("_dv")));
        assertThat(plan.naming().nameFor(attribute("title")), equalTo("title_dv"));
        assertThat(plan.naming().nameFor(attribute("author")), equalTo("author_dv"));
    }

    public void testDenseVectorSuffixOverSingleField() {
        assumeDenseVectorNamingEnabled();
        var plan = as(processingCommand("DENSE_VECTOR suffix = \"_dv\" ON title WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(plan.fields(), equalToIgnoringIds(List.of(attribute("title"))));
        assertThat(plan.naming().nameFor(attribute("title")), equalTo("title_dv"));
    }

    public void testDenseVectorSuffixKeywordIsCaseInsensitive() {
        assumeDenseVectorNamingEnabled();
        for (String keyword : List.of("suffix", "SUFFIX", "Suffix", "sUfFiX")) {
            var plan = as(
                processingCommand("DENSE_VECTOR " + keyword + " = \"_dv\" ON title WITH { \"inference_id\" : \"my-id\" }"),
                DenseVector.class
            );
            assertThat(plan.naming(), equalTo(DenseVector.OutputNaming.suffixed("_dv")));
        }
    }

    /**
     * {@code suffix} is a contextual keyword, never reserved: only a string closed by {@code ON} starts a suffix clause, so an
     * identifier after {@code =} is an ordinary output name and the word stays usable as a column name everywhere else.
     */
    public void testDenseVectorSuffixIsNotAReservedWord() {
        assumeDenseVectorNamingEnabled();
        var asOutputName = as(processingCommand("DENSE_VECTOR suffix = title WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(asOutputName.fields(), equalToIgnoringIds(List.of(attribute("title"))));
        assertThat(asOutputName.naming(), equalTo(DenseVector.OutputNaming.explicit("suffix")));

        var asInputField = as(processingCommand("DENSE_VECTOR vec = suffix WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(asInputField.fields(), equalToIgnoringIds(List.of(attribute("suffix"))));
        assertThat(asInputField.naming(), equalTo(DenseVector.OutputNaming.explicit("vec")));

        var bare = as(processingCommand("DENSE_VECTOR suffix WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(bare.fields(), equalToIgnoringIds(List.of(attribute("suffix"))));
        assertThat(bare.naming(), equalTo(DenseVector.OutputNaming.DEFAULT));

        var inList = as(processingCommand("DENSE_VECTOR suffix, title WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(inList.fields(), equalToIgnoringIds(List.of(attribute("suffix"), attribute("title"))));
        assertThat(inList.naming(), equalTo(DenseVector.OutputNaming.DEFAULT));
    }

    public void testDenseVectorQuotedOutputName() {
        assumeDenseVectorNamingEnabled();
        var plan = as(processingCommand("DENSE_VECTOR `weird name` = title WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(plan.naming(), equalTo(DenseVector.OutputNaming.explicit("weird name")));
    }

    public void testDenseVectorNamingWithChainedClauses() {
        assumeDenseVectorNamingEnabled();
        var outer = as(
            processingCommand(
                "DENSE_VECTOR vec = title WITH { \"inference_id\" : \"endpoint-a\" } "
                    + "| DENSE_VECTOR suffix = \"_dv\" ON author WITH { \"inference_id\" : \"endpoint-b\" }"
            ),
            DenseVector.class
        );
        assertThat(outer.naming(), equalTo(DenseVector.OutputNaming.suffixed("_dv")));
        assertThat(as(outer.child(), DenseVector.class).naming(), equalTo(DenseVector.OutputNaming.explicit("vec")));
    }

    public void testDenseVectorNamingCombinedWithOptions() {
        assumeDenseVectorNamingEnabled();
        var plan = as(
            processingCommand("DENSE_VECTOR vec = title WITH { \"inference_id\" : \"my-id\", \"timeout\" : \"30s\", \"type\" : \"text\" }"),
            DenseVector.class
        );
        assertThat(plan.naming(), equalTo(DenseVector.OutputNaming.explicit("vec")));
        assertThat(plan.inferenceId(), equalTo(literalString("my-id")));
        assertThat(plan.timeout(), equalTo(TimeValue.timeValueSeconds(30)));
    }

    public void testDenseVectorInvalidSuffixKeyword() {
        assumeDenseVectorNamingEnabled();
        expectError(
            "FROM books | DENSE_VECTOR prefix = \"_dv\" ON title WITH { \"inference_id\" : \"my-id\" }",
            "Invalid modifier [prefix] in DENSE_VECTOR, expected [suffix]"
        );
    }

    public void testDenseVectorExplicitNameRejectsMultipleFields() {
        assumeDenseVectorNamingEnabled();
        expectError(
            "FROM books | DENSE_VECTOR vec = title, author WITH { \"inference_id\" : \"my-id\" }",
            "Naming a single output column with [=] in DENSE_VECTOR requires exactly one input field, found [2]"
        );
    }

    public void testDenseVectorSuffixRequiresOn() {
        assumeDenseVectorNamingEnabled();
        expectError("FROM books | DENSE_VECTOR suffix = \"_dv\" title", "Missing [ON] after [suffix = \"_dv\"] in DENSE_VECTOR");
        expectError("FROM books | DENSE_VECTOR suffix = \"_dv\"", "Missing [ON] after [suffix = \"_dv\"] in DENSE_VECTOR");
    }

    /**
     * A whitespace-only suffix is rejected alongside the empty one: it would produce a column differing from its input only by
     * trailing spaces. Mirrors {@code esql.command.dense_vector.default_inference_id}, which rejects blank-but-non-empty.
     */
    public void testBlankSuffixRejected() {
        assumeDenseVectorNamingEnabled();
        for (String suffix : List.of("", " ", "   ", "\t")) {
            expectError(
                "FROM books | DENSE_VECTOR suffix = \"" + suffix + "\" ON title WITH { \"inference_id\" : \"my-id\" }",
                "Option [suffix] in DENSE_VECTOR must not be blank"
            );
        }
    }

    /**
     * {@code qualifiedName} reaches {@code parameter} through {@code identifierOrParameter}, so a parameter can name the output;
     * {@code string} is {@code QUOTED_STRING} only, so a suffix cannot be parameterised. Pinned because the asymmetry surprises.
     */
    public void testDenseVectorNamingWithParameters() {
        assumeDenseVectorNamingEnabled();
        var params = new QueryParams(List.of(paramAsIdentifier("name", "vec")));
        var plan = as(
            TEST_PARSER.parseQuery("row a = 1 | DENSE_VECTOR ?name = title WITH { \"inference_id\" : \"my-id\" }", params),
            DenseVector.class
        );
        assertThat(plan.naming(), equalTo(DenseVector.OutputNaming.explicit("vec")));

        // A parameter is a qualifiedName, so this reads as the target form naming `suffix` from field `?s`; the trailing ON is
        // then unexpected, which is how a parameterised suffix fails.
        expectError("FROM books | DENSE_VECTOR suffix = ?s ON title", "mismatched input 'ON'");
    }

    /** {@code visitIdentifier} unquotes, so a backticked keyword still starts the suffix clause. Same as HIGHLIGHT's prefix. */
    public void testDenseVectorQuotedSuffixKeyword() {
        assumeDenseVectorNamingEnabled();
        var plan = as(
            processingCommand("DENSE_VECTOR `suffix` = \"_dv\" ON title WITH { \"inference_id\" : \"my-id\" }"),
            DenseVector.class
        );
        assertThat(plan.naming(), equalTo(DenseVector.OutputNaming.suffixed("_dv")));
    }

    public void testDenseVectorNonStringSuffixRejected() {
        assumeDenseVectorNamingEnabled();
        expectError("FROM books | DENSE_VECTOR suffix = 3 ON title", "mismatched input '3'");
    }

    /** Wildcards stay unsupported in the field list whichever naming form introduces it. */
    public void testDenseVectorWildcardNotSupportedWithNaming() {
        assumeDenseVectorNamingEnabled();
        expectError("FROM books | DENSE_VECTOR vec = titl*", "extraneous input '*'");
        expectError("FROM books | DENSE_VECTOR suffix = \"_dv\" ON titl*", "extraneous input '*'");
    }

    /**
     * A literal is not accepted as input. {@code name = "text"} shares its head with the suffix clause, so the grammar carries a
     * dedicated alternative for it purely to let the builder report the literal rather than a missing {@code ON}.
     */
    public void testDenseVectorLiteralInputNotSupported() {
        assumeDenseVectorNamingEnabled();
        expectError(
            "FROM books | DENSE_VECTOR vec = \"some text\"",
            "DENSE_VECTOR input must be a field name, found string literal [\"some text\"]"
        );
        expectError(
            "FROM books | DENSE_VECTOR vec = \"some text\" WITH { \"inference_id\" : \"my-id\" }",
            "DENSE_VECTOR input must be a field name, found string literal [\"some text\"]"
        );
        expectError(
            "FROM books | DENSE_VECTOR \"some text\"",
            "DENSE_VECTOR input must be a field name, found string literal [\"some text\"]"
        );
    }

    /**
     * A qualifier identifies where a column came from, so it is meaningful on the input side and is carried through to the
     * attribute. Only the output name rejects it, since that name is being defined rather than referenced.
     */
    public void testDenseVectorInputAcceptsQualifiers() {
        assumeDenseVectorNamingEnabled();
        assumeTrue("Requires qualifier support", EsqlCapabilities.Cap.NAME_QUALIFIERS.isEnabled());
        var plan = as(processingCommand("DENSE_VECTOR vec = [idx].[title] WITH { \"inference_id\" : \"my-id\" }"), DenseVector.class);
        assertThat(plan.fields(), hasSize(1));
        UnresolvedAttribute field = as(plan.fields().get(0), UnresolvedAttribute.class);
        assertThat(field.qualifier(), equalTo("idx"));
        assertThat(field.name(), equalTo("title"));
        assertThat(plan.naming(), equalTo(DenseVector.OutputNaming.explicit("vec")));
    }

    public void testDenseVectorOutputNameRejectsQualifiers() {
        assumeDenseVectorNamingEnabled();
        assumeTrue("Requires qualifier support", EsqlCapabilities.Cap.NAME_QUALIFIERS.isEnabled());
        expectError(
            "FROM books | DENSE_VECTOR [idx].[vec] = title WITH { \"inference_id\" : \"my-id\" }",
            "Qualified names are not supported in field definitions, found [[idx].[vec]]"
        );
    }

    public void testDenseVectorNamingMissingOperands() {
        assumeDenseVectorNamingEnabled();
        expectError("FROM books | DENSE_VECTOR vec = ", "DENSE_VECTOR requires at least one input field");
        expectError("FROM books | DENSE_VECTOR suffix = \"_dv\" ON ", "DENSE_VECTOR requires at least one input field");
    }

    public void testSample() {
        assumeTrue("SAMPLE requires corresponding capability", EsqlCapabilities.Cap.SAMPLE_V3.isEnabled());
        expectError("FROM test | SAMPLE .1 2", "line 1:23: extraneous input '2' expecting <EOF>");
        expectError("FROM test | SAMPLE .1 \"2\"", "line 1:23: extraneous input '\"2\"' expecting <EOF>");
        expectError(
            "FROM test | SAMPLE 1",
            "line 1:13: invalid value for SAMPLE probability [1], expecting a number between 0 and 1, exclusive"
        );
        expectThrows(
            ParsingException.class,
            startsWith("line 1:19: mismatched input '<EOF>' expecting {"),
            () -> query("FROM test | SAMPLE")
        );
    }

    static Alias alias(String name, Expression value) {
        return new Alias(EMPTY, name, value);
    }

    public void testValidFuse() {
        LogicalPlan plan = query("""
                FROM foo* METADATA _id, _index, _score
                | FORK ( WHERE a:"baz" )
                       ( WHERE b:"bar" )
                | FUSE
            """);

        var fuse = as(plan, Fuse.class);
        assertThat(fuse.keys().size(), equalTo(2));
        assertThat(fuse.keys().get(0), instanceOf(UnresolvedAttribute.class));
        assertThat(fuse.keys().get(0).name(), equalTo("_id"));
        assertThat(fuse.keys().get(1), instanceOf(UnresolvedAttribute.class));
        assertThat(fuse.keys().get(1).name(), equalTo("_index"));
        assertThat(fuse.discriminator().name(), equalTo("_fork"));
        assertThat(fuse.score().name(), equalTo("_score"));
        assertThat(fuse.fuseType(), equalTo(Fuse.FuseType.RRF));

        assertThat(fuse.child(), instanceOf(Fork.class));

        plan = query("""
                FROM foo* METADATA _id, _index, _score
                | FORK ( WHERE a:"baz" )
                       ( WHERE b:"bar" )
                | FUSE RRF
            """);

        fuse = as(plan, Fuse.class);
        assertThat(fuse.fuseType(), equalTo(Fuse.FuseType.RRF));
        assertThat(fuse.child(), instanceOf(Fork.class));

        plan = query("""
                FROM foo* METADATA _id, _index, _score
                | FORK ( WHERE a:"baz" )
                       ( WHERE b:"bar" )
                | FUSE LINEAR
            """);

        fuse = as(plan, Fuse.class);
        assertThat(fuse.fuseType(), equalTo(Fuse.FuseType.LINEAR));

        assertThat(fuse.child(), instanceOf(Fork.class));

        plan = query("""
                FROM foo* METADATA _id, _index, _score
                | FORK ( WHERE a:"baz" )
                       ( WHERE b:"bar" )
                | FUSE WITH {"rank_constant": 15, "weights": {"fork1": 0.33 } }
            """);

        fuse = as(plan, Fuse.class);
        assertThat(fuse.fuseType(), equalTo(Fuse.FuseType.RRF));
        MapExpression options = fuse.options();
        assertThat(options.get("rank_constant"), equalTo(Literal.integer(null, 15)));
        assertThat(options.get("weights"), instanceOf(MapExpression.class));
        assertThat(((MapExpression) options.get("weights")).get("fork1"), equalTo(Literal.fromDouble(null, 0.33)));

        assertThat(fuse.child(), instanceOf(Fork.class));

        plan = query("""
                FROM foo* METADATA _id, _index, _score
                | FORK ( WHERE a:"baz" )
                       ( WHERE b:"bar" )
                | FUSE SCORE BY my_score KEY BY my_key1,my_key2 GROUP BY my_group WITH {"rank_constant": 15 }
            """);

        fuse = as(plan, Fuse.class);
        assertThat(fuse.keys().size(), equalTo(2));
        assertThat(fuse.keys().get(0), instanceOf(UnresolvedAttribute.class));
        assertThat(fuse.keys().get(0).name(), equalTo("my_key1"));
        assertThat(fuse.keys().get(1), instanceOf(UnresolvedAttribute.class));
        assertThat(fuse.keys().get(1).name(), equalTo("my_key2"));
        assertThat(fuse.discriminator().name(), equalTo("my_group"));
        assertThat(fuse.score().name(), equalTo("my_score"));
        assertThat(fuse.fuseType(), equalTo(Fuse.FuseType.RRF));
        options = fuse.options();
        assertThat(options.get("rank_constant"), equalTo(Literal.integer(null, 15)));

        plan = query("""
                FROM foo* METADATA _id, _index, _score
                | FORK ( WHERE a:"baz" )
                       ( WHERE b:"bar" )
                | FUSE GROUP BY my_group KEY BY my_key1,my_key2 SCORE BY my_score WITH {"rank_constant": 15 }
            """);

        fuse = as(plan, Fuse.class);
        assertThat(fuse.keys().size(), equalTo(2));
        assertThat(fuse.keys().get(0), instanceOf(UnresolvedAttribute.class));
        assertThat(fuse.keys().get(0).name(), equalTo("my_key1"));
        assertThat(fuse.keys().get(1), instanceOf(UnresolvedAttribute.class));
        assertThat(fuse.keys().get(1).name(), equalTo("my_key2"));
        assertThat(fuse.discriminator().name(), equalTo("my_group"));
        assertThat(fuse.score().name(), equalTo("my_score"));
        assertThat(fuse.fuseType(), equalTo(Fuse.FuseType.RRF));
        options = fuse.options();
        assertThat(options.get("rank_constant"), equalTo(Literal.integer(null, 15)));

        plan = query("""
                FROM foo* METADATA _id, _index, _score
                | EVAL a.b = my_group
                | FORK ( WHERE a:"baz" )
                       ( WHERE b:"bar" )
                | FUSE GROUP BY a.b KEY BY my_key1,my_key2 SCORE BY my_score WITH {"rank_constant": 15 }
            """);

        fuse = as(plan, Fuse.class);
        assertThat(fuse.keys().size(), equalTo(2));
        assertThat(fuse.keys().get(0), instanceOf(UnresolvedAttribute.class));
        assertThat(fuse.keys().get(0).name(), equalTo("my_key1"));
        assertThat(fuse.keys().get(1), instanceOf(UnresolvedAttribute.class));
        assertThat(fuse.keys().get(1).name(), equalTo("my_key2"));
        assertThat(fuse.discriminator().name(), equalTo("a.b"));
        assertThat(fuse.score().name(), equalTo("my_score"));
        assertThat(fuse.fuseType(), equalTo(Fuse.FuseType.RRF));
        options = fuse.options();
        assertThat(options.get("rank_constant"), equalTo(Literal.integer(null, 15)));

        plan = query("""
                FROM foo* METADATA _id, _index, _score
                | EVAL ??p = my_group
                | FORK ( WHERE a:"baz" )
                       ( WHERE b:"bar" )
                | FUSE GROUP BY ??p KEY BY my_key1,my_key2 SCORE BY my_score WITH {"rank_constant": 15 }
            """, new QueryParams(List.of(paramAsConstant("p", "a.b"))));

        fuse = as(plan, Fuse.class);
        assertThat(fuse.keys().size(), equalTo(2));
        assertThat(fuse.keys().get(0), instanceOf(UnresolvedAttribute.class));
        assertThat(fuse.keys().get(0).name(), equalTo("my_key1"));
        assertThat(fuse.keys().get(1), instanceOf(UnresolvedAttribute.class));
        assertThat(fuse.keys().get(1).name(), equalTo("my_key2"));
        assertThat(fuse.discriminator().name(), equalTo("a.b"));
        assertThat(fuse.score().name(), equalTo("my_score"));
        assertThat(fuse.fuseType(), equalTo(Fuse.FuseType.RRF));
        options = fuse.options();
        assertThat(options.get("rank_constant"), equalTo(Literal.integer(null, 15)));
    }

    public void testInvalidFuse() {
        String queryPrefix = "from test metadata _score, _index, _id | fork (where true) (where true)";

        expectError(queryPrefix + " | FUSE BLA", "line 1:75: Fuse type BLA is not supported");

        expectError(queryPrefix + " | FUSE WITH 1", "line 1:85: mismatched input '1' expecting '{'");

        expectError(
            queryPrefix + " | FUSE  WITH {\"rank_constant\": 15 }  WITH {\"rank_constant\": 15 }",
            "line 1:110: Only one WITH can be specified"
        );

        expectError(queryPrefix + " | FUSE GROUP BY foo SCORE BY my_score GROUP BY bar", "line 1:111: Only one GROUP BY can be specified");

        expectError(
            queryPrefix + " | FUSE SCORE BY my_score GROUP BY bar SCORE BY another_score",
            "line 1:111: Only one SCORE BY can be specified"
        );

        expectError(queryPrefix + " | FUSE KEY BY bar SCORE BY another_score KEY BY bar", "line 1:114: Only one KEY BY can be specified");

        expectError(queryPrefix + " | FUSE GROUP BY foo SCORE BY my_score LINEAR", "line 1:111: extraneous input 'LINEAR' expecting <EOF>");

        expectError(queryPrefix + " | FUSE KEY BY CONCAT(key1, key2)", "line 1:93: token recognition error at: '('");
    }

    public void testUnclosedParenthesis() {
        String[] queries = {
            "row a = )",
            "row ]",
            "from source | eval x = [1,2,3]]",
            "ROW x = 1 | KEEP x )",
            "ROW x = 1 | DROP x )",
            "ROW a = [1, 2] | RENAME a =b)",
            "ROW a = [1, 2] | MV_EXPAND a)",
            "from test | enrich a on b)" };
        for (String q : queries) {
            expectError(q, "Invalid query");
        }
    }

    public void testBracketsInIndexNames() {

        List<String> patterns = List.of(
            "(",
            ")",
            "()",
            "(((",
            ")))",
            "(test",
            "test)",
            "(test)",
            "te()st",
            "concat(foo,bar)",
            "((((()))))",
            "(((abc)))",
            "*()*",
            "*test()*"
        );

        for (String pattern : patterns) {
            expectErrorForBracketsWithoutQuotes(pattern);
            expectSuccessForBracketsWithinQuotes(pattern);
        }

        expectError("from test)", "line -1:-1: Invalid query [from test)]");
        // On a dev build a name followed by '(' opens a source function call, so the error falls on what follows
        // the call; on a release build the predicate stops the token and this is what it has always been.
        if (Build.current().isSnapshot()) {
            expectError("from te()st", "line 1:10: extraneous input 'st' expecting <EOF>");
        } else {
            expectError("from te()st", "line 1:8: mismatched input '(' expecting {<EOF>, '|', '::', ',', 'metadata'");
        }
        expectError("from test | enrich foo)", "line -1:-1: Invalid query [from test | enrich foo)]");
        expectError("from test | lookup join foo) on bar", "line 1:28: token recognition error at: ')'");
        if (EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()) {
            expectError("from test | lookup join foo) on bar1 > bar2", "line 1:28: token recognition error at: ')'");
        }
    }

    private void expectErrorForBracketsWithoutQuotes(String pattern) {
        expectThrows(ParsingException.class, () -> processingCommand("from " + pattern));

        expectThrows(ParsingException.class, () -> processingCommand("from *:" + pattern));

        expectThrows(ParsingException.class, () -> processingCommand("from remote1:" + pattern + ",remote2:" + pattern));

        expectThrows(ParsingException.class, () -> processingCommand("from test | lookup join " + pattern + " on bar"));
        expectThrows(ParsingException.class, () -> processingCommand("from test | lookup join " + pattern + " on bar1  < bar2"));

        expectThrows(ParsingException.class, () -> processingCommand("from test | enrich " + pattern));
    }

    private void expectSuccessForBracketsWithinQuotes(String indexName) {
        LogicalPlan plan = query("from \"" + indexName + "\"");
        UnresolvedRelation from = as(plan, UnresolvedRelation.class);
        assertThat(from.indexPattern().indexPattern(), is(indexName));

        plan = query("from \"*:" + indexName + "\"");
        from = as(plan, UnresolvedRelation.class);
        assertThat(from.indexPattern().indexPattern(), is("*:" + indexName));

        plan = query("from \"remote1:" + indexName + ",remote2:" + indexName + "\"");
        from = as(plan, UnresolvedRelation.class);
        assertThat(from.indexPattern().indexPattern(), is("remote1:" + indexName + ",remote2:" + indexName));

        plan = query("from test | enrich \"" + indexName + "\"");
        Enrich enrich = as(plan, Enrich.class);
        assertThat(enrich.policyName().fold(FoldContext.small()), is(toBytesRef(indexName)));
        as(enrich.child(), UnresolvedRelation.class);

        if (indexName.contains("*")) {
            expectThrows(ParsingException.class, () -> processingCommand("from test | lookup join \"" + indexName + "\" on bar"));
            expectThrows(ParsingException.class, () -> processingCommand("from test | lookup join \"" + indexName + "\" on bar1 > bar2"));
        } else {
            plan = query("from test | lookup join \"" + indexName + "\" on bar");
            LookupJoin lookup = as(plan, LookupJoin.class);
            UnresolvedRelation right = as(lookup.right(), UnresolvedRelation.class);
            assertThat(right.indexPattern().indexPattern(), is(indexName));
            if (EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()) {
                plan = query("from test | lookup join \"" + indexName + "\" on bar1 <= bar2");
                lookup = as(plan, LookupJoin.class);
                right = as(lookup.right(), UnresolvedRelation.class);
                assertThat(right.indexPattern().indexPattern(), is(indexName));
            }
        }
    }

    /**
     * Tests the inline cast syntax {@code <value>::<type>} for all supported types and
     * builds a little json report of the valid types.
     */
    public void testInlineCast() throws IOException {
        EsqlFunctionRegistry registry = TEST_FUNCTION_REGISTRY;
        Path dir = PathUtils.get(System.getProperty("java.io.tmpdir"))
            .resolve("query-languages")
            .resolve("esql")
            .resolve("kibana")
            .resolve("definition");
        Files.createDirectories(dir);
        Path file = dir.resolve("inline_cast.json");
        try (XContentBuilder report = JsonXContent.contentBuilder().humanReadable(true).prettyPrint().lfAtEnd()) {
            report.startObject();
            List<String> namesAndAliases = new ArrayList<>(DataType.namesAndAliases());
            Collections.sort(namesAndAliases);
            for (String nameOrAlias : namesAndAliases) {
                DataType expectedType = DataType.fromNameOrAlias(nameOrAlias);
                if (EsqlDataTypeConverter.converterFunctionFactory(expectedType) == null) {
                    continue;
                }
                LogicalPlan plan = TEST_PARSER.parseQuery("ROW a = 1::" + nameOrAlias);
                Row row = as(plan, Row.class);
                assertThat(row.fields(), hasSize(1));
                org.elasticsearch.xpack.esql.core.expression.function.Function functionCall =
                    (org.elasticsearch.xpack.esql.core.expression.function.Function) row.fields().get(0).child();
                assertThat(functionCall.dataType(), equalTo(expectedType));
                report.field(nameOrAlias, registry.snapshotRegistry().functionName(functionCall.getClass()).toLowerCase(Locale.ROOT));
            }
            if (EsqlCapabilities.Cap.TO_COUNTER.isEnabled()) {
                // counter is a virtual cast target — not a real DataType — so it is not in namesAndAliases()
                LogicalPlan plan = TEST_PARSER.parseQuery("ROW a = 1::" + DataType.COUNTER_CAST_NAME);
                Row row = as(plan, Row.class);
                assertThat(row.fields(), hasSize(1));
                org.elasticsearch.xpack.esql.core.expression.function.Function functionCall =
                    (org.elasticsearch.xpack.esql.core.expression.function.Function) row.fields().get(0).child();
                assertThat(functionCall, instanceOf(ToCounter.class));
                report.field(DataType.COUNTER_CAST_NAME, ToCounter.DEFINITION.name());
            }
            if (EsqlCapabilities.Cap.TO_GAUGE.isEnabled()) {
                // gauge is a virtual cast target — not a real DataType — so it is not in namesAndAliases()
                LogicalPlan plan = TEST_PARSER.parseQuery("ROW a = 1::" + DataType.GAUGE_CAST_NAME);
                Row row = as(plan, Row.class);
                assertThat(row.fields(), hasSize(1));
                org.elasticsearch.xpack.esql.core.expression.function.Function functionCall =
                    (org.elasticsearch.xpack.esql.core.expression.function.Function) row.fields().get(0).child();
                assertThat(functionCall, instanceOf(ToGauge.class));
                report.field(DataType.GAUGE_CAST_NAME, ToGauge.DEFINITION.name());
            }
            report.endObject();
            String rendered = Strings.toString(report);
            (new TestInlineCastDocsSupport(rendered)).renderDocs();
        }
        logger.info("Wrote to file: {}", file);
    }

    private static class TestInlineCastDocsSupport extends DocsV3Support {
        private final String rendered;

        protected TestInlineCastDocsSupport(String rendered) {
            super(null, "inline_cast", StatementParserTests.class, Set::of, new DocsV3Support.WriteCallbacks());
            this.rendered = rendered;
        }

        @Override
        protected void renderDocs() throws IOException {
            this.writeToTempKibanaDir("definition", "json", rendered);
        }
    }

    public void testTooBigQuery() {
        StringBuilder query = new StringBuilder("FROM foo | EVAL a = a");
        while (query.length() < EsqlParser.MAX_LENGTH) {
            query.append(", a = CONCAT(a, a)");
        }
        expectError(query.toString(), "-1:-1: ESQL statement is too large [1000011 characters > 1000000]");
    }

    public void testInvalidLimit() {
        assertLimitWithAndWithoutParams("foo", "\"foo\"", DataType.KEYWORD);
        assertLimitWithAndWithoutParams(1.2, "1.2", DataType.DOUBLE);
        assertLimitWithAndWithoutParams(-1, "-1", DataType.INTEGER);
        assertLimitWithAndWithoutParams(true, "true", DataType.BOOLEAN);
        assertLimitWithAndWithoutParams(false, "false", DataType.BOOLEAN);
        assertLimitWithAndWithoutParams(null, "null", DataType.NULL);
    }

    private void assertLimitWithAndWithoutParams(Object value, String valueText, DataType type) {
        expectError(
            "row a = 1 | limit " + valueText,
            "1:13: value of [limit "
                + valueText
                + "] must be a non negative integer, found value ["
                + valueText
                + "] type ["
                + type.typeName()
                + "]"
        );

        expectError(
            "row a = 1 | limit ?param",
            List.of(new QueryParam("param", value, type, ParserUtils.ParamClassification.VALUE)),
            "1:13: value of [limit ?param] must be a non negative integer, found value [?param] type [" + type.typeName() + "]"
        );

    }

    public void testMMRCommandWithLimitOnly() {
        var cmd = processingCommand("mmr on dense_embedding limit 10");
        assertEquals(MMR.class, cmd.getClass());
        MMR mmrCmd = (MMR) cmd;

        assertThat(mmrCmd.diversifyField(), equalToIgnoringIds(attribute("dense_embedding")));
        assertEquals(integer(10), mmrCmd.limit());
        assertNull(mmrCmd.queryVector());
        assertNull(mmrCmd.options());
    }

    public void testMMRCommandWithLimitAndLambda() {
        var cmd = processingCommand("mmr on dense_embedding limit 10 with { \"lambda\": 0.5 }");
        assertEquals(MMR.class, cmd.getClass());
        MMR mmrCmd = (MMR) cmd;

        assertThat(mmrCmd.diversifyField(), equalToIgnoringIds(attribute("dense_embedding")));

        assertEquals(integer(10), mmrCmd.limit());
        assertEquals(mapExpression(Map.of("lambda", 0.5)), mmrCmd.options());

        assertNull(mmrCmd.queryVector());
    }

    public void testMMRCommandWithConstantQueryVector() {
        var mmrCmd = as(processingCommand("mmr [0.5, 0.4, 0.3, 0.2] on dense_embedding limit 10 with { \"lambda\": 0.5 }"), MMR.class);
        assertThat(mmrCmd.diversifyField(), equalToIgnoringIds(attribute("dense_embedding")));

        assertEquals(integer(10), mmrCmd.limit());
        assertEquals(mapExpression(Map.of("lambda", 0.5)), mmrCmd.options());
        assertEquals(literalDoubles(0.5, 0.4, 0.3, 0.2), mmrCmd.queryVector());
    }

    public void testMMRCommandWithByteVectorQuery() {
        var mmrByteArray = as(processingCommand("mmr [17, 48, 56] on dense_embedding limit 10 with { \"lambda\": 0.5 }"), MMR.class);
        assertThat(mmrByteArray.diversifyField(), equalToIgnoringIds(attribute("dense_embedding")));
        assertEquals(integer(10), mmrByteArray.limit());
        assertEquals(mapExpression(Map.of("lambda", 0.5)), mmrByteArray.options());
        assertEquals(integers(17, 48, 56), mmrByteArray.queryVector());

        var mmrByteArrayString = as(processingCommand("mmr \"113038\" on dense_embedding limit 50 with { \"lambda\": 0.8 }"), MMR.class);
        assertThat(mmrByteArrayString.diversifyField(), equalToIgnoringIds(attribute("dense_embedding")));
        assertEquals(integer(50), mmrByteArrayString.limit());
        assertEquals(mapExpression(Map.of("lambda", 0.8)), mmrByteArrayString.options());
        assertEquals(literalString("113038"), mmrByteArrayString.queryVector());
    }

    public void testMMRCommandWithFieldQueryVector() {
        var queryVectorParam = List.of(0.5, 0.4, 0.3, 0.2);

        var queryParams = new QueryParams(List.of(paramAsConstant("query_vector_field", queryVectorParam)));
        var mmrCmd = as(
            TEST_PARSER.parseQuery("row a = 1 | mmr ?query_vector_field on dense_embedding limit 10 with { \"lambda\": 0.5 }", queryParams),
            MMR.class
        );

        assertThat(mmrCmd.diversifyField(), equalToIgnoringIds(attribute("dense_embedding")));
        assertEquals(integer(10), mmrCmd.limit());
        assertEquals(mapExpression(Map.of("lambda", 0.5)), mmrCmd.options());
        assertEquals(literalDoubles(0.5, 0.4, 0.3, 0.2), mmrCmd.queryVector());
    }

    public void testMMRCommandWithTextEmbeddingQueryVector() {
        var mmrCmd = as(
            processingCommand(
                "mmr TEXT_EMBEDDING(\"test text\", \"test_inference_id\") on dense_embedding limit 10 with { \"lambda\": 0.5 }"
            ),
            MMR.class
        );

        assertThat(mmrCmd.diversifyField(), equalToIgnoringIds(attribute("dense_embedding")));

        assertEquals(integer(10), mmrCmd.limit());
        assertEquals(mapExpression(Map.of("lambda", 0.5)), mmrCmd.options());

        Expression queryVectorExpression = mmrCmd.queryVector();
        if (queryVectorExpression instanceof UnresolvedFunction uaFunctioon) {
            assertThat(uaFunctioon.name(), equalTo("TEXT_EMBEDDING"));
            assertThat(uaFunctioon.source().text(), equalTo("TEXT_EMBEDDING(\"test text\", \"test_inference_id\")"));
        } else {
            fail("query vector expression [" + queryVectorExpression + "] is not a literal double collection");
        }
    }

    public void testInvalidMMRCommands() {
        expectError("row a = 1 | mmr on some_field", "line 1:30: mismatched input '<EOF>' expecting {'.', MMR_LIMIT}");
        expectError("row a = 1 | mmr on some_field limit", "line 1:36: mismatched input '<EOF>' expecting {INTEGER_LITERAL, '+', '-'}");
        expectError(
            "row a = 1 | mmr on some_field limit 5 {\"unknown\": true}",
            "line 1:39: mismatched input '{' expecting {<EOF>, '|', 'with'}"
        );
        expectError("row a = 1 | mmr on some_field limit 2.5", "line 1:37: mismatched input '2.5' expecting {INTEGER_LITERAL, '+', '-'}");
    }

    public void testInvalidSample() {
        expectError(
            "row a = 1 | sample \"foo\"",
            "1:13: invalid value for SAMPLE probability [foo], expecting a number between 0 and 1, exclusive"
        );
        expectError(
            "row a = 1 | sample -1.0",
            "1:13: invalid value for SAMPLE probability [-1.0], expecting a number between 0 and 1, exclusive"
        );
        expectError(
            "row a = 1 | sample 0",
            "1:13: invalid value for SAMPLE probability [0], expecting a number between 0 and 1, exclusive"
        );
        expectError(
            "row a = 1 | sample 1",
            "1:13: invalid value for SAMPLE probability [1], expecting a number between 0 and 1, exclusive"
        );
    }

    public void testUriPartsCommand() {
        assumeTrue("requires uri_parts command capability", EsqlCapabilities.Cap.URI_PARTS_COMMAND.isEnabled());
        LogicalPlan cmd = processingCommand("uri_parts p = a");
        UriParts parts = as(cmd, UriParts.class);
        assertEqualsIgnoringIds(attribute("a"), parts.getInput());

        // Dynamically get expected field names
        List<String> expectedFieldNames = UriPartsFunctionBridge.getAllOutputFields()
            .keySet()
            .stream()
            .map(name -> "p." + name)
            .collect(Collectors.toList());

        List<String> actualFieldNames = parts.generatedAttributes().stream().map(NamedExpression::name).collect(Collectors.toList());
        assertEquals(expectedFieldNames, actualFieldNames);
    }

    public void testRegisteredDomainCommand() {
        assumeTrue("requires registered_domain command capability", EsqlCapabilities.Cap.REGISTERED_DOMAIN_COMMAND.isEnabled());
        LogicalPlan cmd = processingCommand("registered_domain rd = a");
        RegisteredDomain domain = as(cmd, RegisteredDomain.class);
        assertEqualsIgnoringIds(attribute("a"), domain.getInput());

        List<String> expectedFieldNames = RegisteredDomainFunctionBridge.getAllOutputFields()
            .keySet()
            .stream()
            .map(name -> "rd." + name)
            .collect(Collectors.toList());

        List<String> actualFieldNames = domain.generatedAttributes().stream().map(NamedExpression::name).collect(Collectors.toList());
        assertEquals(expectedFieldNames, actualFieldNames);
    }

    public void testUserAgentCommand() {
        assumeTrue("requires user_agent command capability", EsqlCapabilities.Cap.USER_AGENT_COMMAND.isEnabled());
        LogicalPlan cmd = processingCommand("user_agent ua = a ");
        UserAgent ua = as(cmd, UserAgent.class);
        assertEqualsIgnoringIds(attribute("a"), ua.getInput());
        assertFalse(ua.extractDeviceType());
        assertEquals("_default_", ua.regexFile());

        List<String> expectedFieldNames = UserAgentFunctionBridge.getAllOutputFields()
            .keySet()
            .stream()
            .filter(name -> name.equals("device.type") == false)
            .map(name -> "ua." + name)
            .collect(Collectors.toList());

        List<String> actualFieldNames = ua.generatedAttributes().stream().map(NamedExpression::name).collect(Collectors.toList());
        assertEquals(expectedFieldNames, actualFieldNames);
    }

    public void testUserAgentCommandWithOptions() {
        assumeTrue("requires user_agent command capability", EsqlCapabilities.Cap.USER_AGENT_COMMAND.isEnabled());
        LogicalPlan cmd = processingCommand("user_agent ua = a WITH { \"regex_file\": \"custom\", \"extract_device_type\": true }");
        UserAgent ua = as(cmd, UserAgent.class);
        assertEqualsIgnoringIds(attribute("a"), ua.getInput());
        assertTrue(ua.extractDeviceType());
        assertEquals("custom", ua.regexFile());

        List<String> expectedFieldNames = UserAgentFunctionBridge.getAllOutputFields()
            .keySet()
            .stream()
            .map(name -> "ua." + name)
            .collect(Collectors.toList());

        List<String> actualFieldNames = ua.generatedAttributes().stream().map(NamedExpression::name).collect(Collectors.toList());
        assertEquals(expectedFieldNames, actualFieldNames);
    }

    public void testUserAgentCommandWithProperties() {
        assumeTrue("requires user_agent command capability", EsqlCapabilities.Cap.USER_AGENT_COMMAND.isEnabled());
        LogicalPlan cmd = processingCommand("user_agent ua = a WITH { \"properties\": [\"name\", \"os\"] }");
        UserAgent ua = as(cmd, UserAgent.class);

        List<String> expectedFieldNames = List.of("ua.name", "ua.os.name", "ua.os.version", "ua.os.full");

        List<String> actualFieldNames = ua.generatedAttributes().stream().map(NamedExpression::name).collect(Collectors.toList());
        assertEquals(expectedFieldNames, actualFieldNames);
    }

    public void testUserAgentCommandInvalidOption() {
        assumeTrue("requires user_agent command capability", EsqlCapabilities.Cap.USER_AGENT_COMMAND.isEnabled());
        expectError(
            "row a = \"test\" | user_agent ua = a WITH { \"unknown_option\": \"value\" }",
            "Invalid option [unknown_option] in USER_AGENT"
        );
    }

    public void testUserAgentCommandOriginalIgnored() {
        assumeTrue("requires user_agent command capability", EsqlCapabilities.Cap.USER_AGENT_COMMAND.isEnabled());
        LogicalPlan cmd = processingCommand("user_agent ua = a WITH { \"original\": true }");
        UserAgent ua = as(cmd, UserAgent.class);
        assertEqualsIgnoringIds(attribute("a"), ua.getInput());
    }

    // --- IP_LOCATION tests ---

    public void testIpLocationCommand() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        LogicalPlan cmd = processingCommand("ip_location g = a");
        UnresolvedIpLocation ip = as(cmd, UnresolvedIpLocation.class);
        assertEqualsIgnoringIds(attribute("a"), ip.input());
        assertEquals("GeoLite2-City.mmdb", ip.databaseFile());
        assertTrue(ip.firstOnly());
        assertNull(ip.properties());
    }

    public void testIpLocationCommandWithOptions() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        LogicalPlan cmd = processingCommand(
            "ip_location g = a WITH { \"database_file\": \"GeoLite2-Country.mmdb\", \"first_only\": false }"
        );
        UnresolvedIpLocation ip = as(cmd, UnresolvedIpLocation.class);
        assertEqualsIgnoringIds(attribute("a"), ip.input());
        assertEquals("GeoLite2-Country.mmdb", ip.databaseFile());
        assertFalse(ip.firstOnly());
    }

    public void testIpLocationCommandWithProperties() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        LogicalPlan cmd = processingCommand("ip_location g = a WITH { \"properties\": [\"city_name\", \"country_iso_code\"] }");
        UnresolvedIpLocation ip = as(cmd, UnresolvedIpLocation.class);
        assertEquals(List.of("city_name", "country_iso_code"), ip.properties());
    }

    public void testIpLocationCommandUnknownOption() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        expectError("row a = \"test\" | ip_location g = a WITH { \"unknown_option\": \"value\" }", "Invalid option");
    }

    public void testIpLocationCommandEmptyPropertiesRejected() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        // ES|QL has no empty-array literal; an empty list is rejected as a syntax error rather than producing zero columns.
        expectError("row a = \"test\" | ip_location g = a WITH { \"properties\": [] }", "no viable alternative at input '[]'");
    }

    public void testIpLocationCommandFirstOnlyAcceptsBothValues() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        LogicalPlan cmdTrue = processingCommand("ip_location g = a WITH { \"first_only\": true }");
        UnresolvedIpLocation ipTrue = as(cmdTrue, UnresolvedIpLocation.class);
        assertTrue(ipTrue.firstOnly());

        LogicalPlan cmdFalse = processingCommand("ip_location g = a WITH { \"first_only\": false }");
        UnresolvedIpLocation ipFalse = as(cmdFalse, UnresolvedIpLocation.class);
        assertFalse(ipFalse.firstOnly());
    }

    public void testIpLocationCommandFirstOnlyTypeMismatch() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        expectError(
            "row a = \"test\" | ip_location g = a WITH { \"first_only\": \"yes\" }",
            "Option [first_only] must be a boolean literal"
        );
    }
}
