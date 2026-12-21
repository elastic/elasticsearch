/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.standard.StandardTokenizer;
import org.apache.lucene.analysis.synonym.SynonymGraphFilter;
import org.apache.lucene.analysis.synonym.SynonymMap;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.CharsRef;
import org.apache.lucene.util.CharsRefBuilder;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.common.unit.Fuzziness;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ConstantEvaluators;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.Operator;
import org.elasticsearch.index.query.ZeroTermsQueryOption;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToText;
import org.elasticsearch.xpack.esql.score.ScoreMapper;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.TEXT;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.VERSION;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.dateNanosToLong;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.dateTimeToLong;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.stringToIP;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.stringToUnsignedLong;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.stringToVersion;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;

/**
 * End-to-end execution tests for runtime {@code match}, where the field is
 * not a Lucene-mapped index field). Unlike {@link MatchTests}, which only checks type resolution and serialization,
 * this builds the actual runtime evaluators and runs them over real {@link Block}s.
 * <p>
 * It covers the two behaviors of runtime match: analyzed full-text matching on a {@code text} field (the
 * {@code to_text(...)} case), and exact value matching on every other type. Multivalue (any-value match), null/missing
 * positions, and the thread-safety of the shared per-thread scratch {@link BytesRef} are exercised too.
 */
public class MatchRuntimeSearchEvaluatorTests extends AbstractRuntimeSearchEvaluatorTests {

    // Option names and values, taken from the classes that define them.
    private static final String OPERATOR = MatchQueryBuilder.OPERATOR_FIELD.getPreferredName();
    private static final String BOOST = AbstractQueryBuilder.BOOST_FIELD.getPreferredName();
    private static final String ZERO_TERMS_QUERY = MatchQueryBuilder.ZERO_TERMS_QUERY_FIELD.getPreferredName();
    private static final String ANALYZER = MatchQueryBuilder.ANALYZER_FIELD.getPreferredName();
    private static final String LENIENT = MatchQueryBuilder.LENIENT_FIELD.getPreferredName();
    private static final String SYNONYMS_PHRASE_QUERY = MatchQueryBuilder.GENERATE_SYNONYMS_PHRASE_QUERY.getPreferredName();
    private static final String FUZZINESS = Fuzziness.FIELD.getPreferredName();
    private static final String MINIMUM_SHOULD_MATCH = MatchQueryBuilder.MINIMUM_SHOULD_MATCH_FIELD.getPreferredName();
    private static final String PREFIX_LENGTH = MatchQueryBuilder.PREFIX_LENGTH_FIELD.getPreferredName();
    private static final String MAX_EXPANSIONS = MatchQueryBuilder.MAX_EXPANSIONS_FIELD.getPreferredName();
    private static final String FUZZY_TRANSPOSITIONS = MatchQueryBuilder.FUZZY_TRANSPOSITIONS_FIELD.getPreferredName();
    private static final String FUZZY_REWRITE = MatchQueryBuilder.FUZZY_REWRITE_FIELD.getPreferredName();

    private static final String OR = Operator.OR.name();
    private static final String AND = Operator.AND.name();
    private static final String ZERO_TERMS_NONE = ZeroTermsQueryOption.NONE.name();
    private static final String ZERO_TERMS_ALL = ZeroTermsQueryOption.ALL.name();
    private static final String DEFAULT_BOOST = String.valueOf(AbstractQueryBuilder.DEFAULT_BOOST);
    private static final String OTHER_BOOST = String.valueOf(AbstractQueryBuilder.DEFAULT_BOOST * 2);
    private static final String STANDARD_ANALYZER = "standard";
    private static final String SYNONYMS_ANALYZER = "synonyms";
    private static final String STOP_ANALYZER = "stop";
    // "the" is a stop word, so the "stop" analyzer leaves a position gap between "quick" and "fox"
    private static final String QUERY_WITH_STOP_WORD = "quick the fox";
    // "is" and "the" are both stop words, so the "stop" analyzer leaves no query terms
    private static final String QUERY_OF_STOP_WORDS = "is the";
    private static final String OTHER_ANALYZER = "whitespace";
    private static final String ONE_EDIT = Fuzziness.ONE.asString();
    private static final String INVALID_ENUM_VALUE = "xyz";
    // "constant_score" with a typo
    private static final String INVALID_FUZZY_REWRITE = "constant_scor";
    private static final String NEGATIVE_NUMBER = "-1";
    private static final String ZERO = "0";
    private static final String INVALID_FUZZINESS = "abc";
    // "standard" with a typo
    private static final String UNKNOWN_ANALYZER = "standrd";

    private static Match runtimeMatch(DataType fieldType, Object queryValue, DataType queryType) {
        ReferenceAttribute field = new ReferenceAttribute(Source.EMPTY, "field", fieldType);
        Literal query = new Literal(Source.EMPTY, queryValue, queryType);
        Match match = new Match(Source.EMPTY, field, query, null);
        assertTrue("expected a runtime search, not a pushed-down query", match.isRuntimeSearch());
        return match;
    }

    private static Match runtimeMatchWithOptions(DataType fieldType, Object queryValue, DataType queryType, MapExpression options) {
        ReferenceAttribute field = new ReferenceAttribute(Source.EMPTY, "field", fieldType);
        Literal query = new Literal(Source.EMPTY, queryValue, queryType);
        Match match = new Match(Source.EMPTY, field, query, options);
        assertTrue("expected a runtime search, not a pushed-down query", match.isRuntimeSearch());
        return match;
    }

    private static Match runtimeMatchOnToText(String valuesAnalyzer, String queryValue, MapExpression matchOptions) {
        ReferenceAttribute child = new ReferenceAttribute(Source.EMPTY, "field", KEYWORD);
        ToText field = new ToText(Source.EMPTY, child, valuesAnalyzer == null ? null : mapOptions("analyzer", valuesAnalyzer));
        Match match = new Match(Source.EMPTY, field, new Literal(Source.EMPTY, new BytesRef(queryValue), KEYWORD), matchOptions);
        assertTrue("expected a runtime search, not a pushed-down query", match.isRuntimeSearch());
        return match;
    }

    /**
     * {@code match(to_text(field), ...)} where {@code field} is normal mapped
     * {@code keyword} {@link FieldAttribute} — not a {@link ReferenceAttribute} standing in for a computed
     * column. This is the inline-{@code to_text}-on-an-indexed-field shape from
     * <a href="https://github.com/elastic/elasticsearch/issues/159265">#159265</a>: {@code to_text} declares that
     * the value must be matched as analyzed {@code text} (see {@link ToText}'s class Javadoc), and that holds
     * regardless of whether the field happens to be indexed, so this must take the runtime path exactly like
     * {@link #runtimeMatchOnToText} does for a non-indexed reference.
     */
    private static Match runtimeMatchOnToTextOverIndexedField(String queryValue) {
        FieldAttribute child = new FieldAttribute(
            Source.EMPTY,
            "field",
            new EsField("field", KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        ToText field = new ToText(Source.EMPTY, child);
        Match match = new Match(Source.EMPTY, field, new Literal(Source.EMPTY, new BytesRef(queryValue), KEYWORD), null);
        assertTrue("expected a runtime search, not a pushed-down query", match.isRuntimeSearch());
        return match;
    }

    /**
     * {@code match(to_string(field), ...)} where {@code field} is a genuine, single-typed, always-mapped
     * {@code text} {@link FieldAttribute} - the mirror-image bug of
     * {@link #runtimeMatchOnToTextOverIndexedField}: {@code TO_STRING} declares that the value must be
     * matched as exact, unanalyzed {@code keyword} text (see {@code ToString}'s class Javadoc: TEXT and
     * KEYWORD are "treated ... almost the same, the main difference is that TEXT is considered to be
     * analyzed, while KEYWORD is not"), and that holds regardless of whether the field happens to be
     * indexed as TEXT, so this must take the runtime path exactly like it would for a non-indexed reference.
     */
    private static Match runtimeMatchOnToStringOverIndexedField(String queryValue) {
        FieldAttribute child = new FieldAttribute(
            Source.EMPTY,
            "field",
            new EsField("field", TEXT, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        ToString field = new ToString(Source.EMPTY, child, TEST_CFG);
        Match match = new Match(Source.EMPTY, field, new Literal(Source.EMPTY, new BytesRef(queryValue), KEYWORD), null);
        assertTrue("expected a runtime search, not a pushed-down query", match.isRuntimeSearch());
        return match;
    }

    /**
     * A runtime {@code match("Fox")} over a reference carrying the whitespace values analyzer as attribute metadata,
     * the {@code EVAL t = to_text(...)} form. The semantics matrix is exercised through the inline {@code to_text}
     * form; the reference form only pins that the second declaration site feeds the same analyzer resolution, so a
     * single case-sensitivity scenario (checked by the boolean and scoring paths) is all it needs.
     */
    private static Match runtimeMatchOnAnalyzedReference() {
        ReferenceAttribute field = new ReferenceAttribute(Source.EMPTY, null, "field", TEXT, Nullability.FALSE, null, false, "whitespace");
        Match match = new Match(Source.EMPTY, field, new Literal(Source.EMPTY, new BytesRef("Fox"), KEYWORD), null);
        assertTrue("expected a runtime search, not a pushed-down query", match.isRuntimeSearch());
        return match;
    }

    // ---- text: analyzed full-text matching (the to_text case) ----

    public void testTextIsAnalyzed() {
        // "brown" matches "Brown" (standard analyzer lowercases) on the first row; no row mentions a dog.
        Boolean[] result = evaluate(runtimeMatch(TEXT, new BytesRef("brown"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("This is a Brown fox"));
            builder.appendBytesRef(new BytesRef("The cat sat on the mat"));
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testTextMatchesAnyTokenWithOrSemantics() {
        // Multi-term query uses OR semantics on the runtime path, so a single shared token is enough to match.
        Boolean[] result = evaluate(
            runtimeMatch(TEXT, new BytesRef("quick turtle"), KEYWORD),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("a quick fox"));
                builder.appendBytesRef(new BytesRef("a slow turtle"));
            })
        );
        assertArrayEquals(new Boolean[] { true, true }, result);
    }

    public void testTextMultiValueAndNull() {
        // Matches if any value in the position matches; a missing value never matches.
        Boolean[] result = evaluate(runtimeMatch(TEXT, new BytesRef("cat"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("brown fox"));
            builder.appendBytesRef(new BytesRef("white cat"));
            builder.endPositionEntry();
            builder.appendNull();
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testTextWithZeroQueryTerms() {
        Boolean[] result = evaluate(runtimeMatch(TEXT, new BytesRef("! ! !"), TEXT), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("This is a Brown fox"));
            builder.appendBytesRef(new BytesRef("The cat sat on the mat"));
        }));
        assertArrayEquals(new Boolean[] { false, false }, result);
    }

    public void testTextAndTermNormalization() {
        Boolean[] result = evaluate(runtimeMatch(TEXT, new BytesRef("cat dog"), TEXT), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("The CAT sat on the mat"));
            builder.appendBytesRef(new BytesRef("LAZY DOG"));
        }));
        assertArrayEquals(new Boolean[] { true, true }, result);
    }

    public void testTextAndMultiTermQuery() {
        Boolean[] result = evaluate(runtimeMatch(TEXT, new BytesRef("fox dog"), TEXT), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("This is a brown fox"));
            builder.appendBytesRef(new BytesRef("This is a brown dog"));
            builder.appendBytesRef(new BytesRef("Just a turtle"));
            builder.appendBytesRef(new BytesRef("This dog is really brown"));
        }));
        assertArrayEquals(new Boolean[] { true, true, false, true }, result);
    }

    public void testTextWithZeroTermsValues() {
        Boolean[] result = evaluate(runtimeMatch(TEXT, new BytesRef("fox"), TEXT), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("! !"));
            builder.appendBytesRef(new BytesRef(""));
        }));
        assertArrayEquals(new Boolean[] { false, false }, result);
    }

    // ---- keyword: exact (unanalyzed) matching ----

    public void testKeywordIsExactAndCaseSensitive() {
        // Unlike text, keyword compares the whole value byte-for-byte: only the exact "hello" matches.
        Boolean[] result = evaluate(runtimeMatch(KEYWORD, new BytesRef("hello"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("Hello"));
            builder.appendBytesRef(new BytesRef("hello"));
            builder.appendBytesRef(new BytesRef("hell"));
        }));
        assertArrayEquals(new Boolean[] { false, true, false }, result);
    }

    public void testKeywordMultiValueAndNull() {
        Boolean[] result = evaluate(runtimeMatch(KEYWORD, new BytesRef("b"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("a"));
            builder.appendBytesRef(new BytesRef("b"));
            builder.endPositionEntry();
            builder.appendNull();
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    // ---- numeric / boolean: exact value matching ----

    public void testLong() {
        Boolean[] result = evaluate(runtimeMatch(LONG, 30L, LONG), factory -> {
            try (var builder = factory.newLongBlockBuilder(3)) {
                builder.appendLong(10L);
                builder.beginPositionEntry();
                builder.appendLong(20L);
                builder.appendLong(30L);
                builder.endPositionEntry();
                builder.appendNull();
                return builder.build();
            }
        });
        assertArrayEquals(new Boolean[] { false, true, false }, result);
    }

    public void testInteger() {
        Boolean[] result = evaluate(runtimeMatch(INTEGER, 7, INTEGER), factory -> {
            try (var builder = factory.newIntBlockBuilder(2)) {
                builder.appendInt(7);
                builder.appendInt(8);
                return builder.build();
            }
        });
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testDouble() {
        Boolean[] result = evaluate(runtimeMatch(DOUBLE, 2.5d, DOUBLE), factory -> {
            try (var builder = factory.newDoubleBlockBuilder(2)) {
                builder.appendDouble(1.5);
                builder.appendDouble(2.5);
                return builder.build();
            }
        });
        assertArrayEquals(new Boolean[] { false, true }, result);
    }

    public void testBoolean() {
        Boolean[] result = evaluate(runtimeMatch(BOOLEAN, true, BOOLEAN), factory -> {
            try (var builder = factory.newBooleanBlockBuilder(3)) {
                builder.appendBoolean(true);
                builder.appendBoolean(false);
                builder.appendNull();
                return builder.build();
            }
        });
        assertArrayEquals(new Boolean[] { true, false, false }, result);
    }

    public void testIp() {
        Boolean[] result = evaluate(runtimeMatch(IP, new BytesRef("10.0.0.2"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(stringToIP("10.0.0.1"));
            builder.beginPositionEntry();
            builder.appendBytesRef(stringToIP("10.0.0.1"));
            builder.appendBytesRef(stringToIP("10.0.0.2"));
            builder.endPositionEntry();
            builder.appendNull();
        }));
        assertArrayEquals(new Boolean[] { false, true, false }, result);
    }

    public void testVersion() {
        Boolean[] result = evaluate(runtimeMatch(VERSION, new BytesRef("1.2.3"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(stringToVersion("1.2.3"));
            builder.appendBytesRef(stringToVersion("1.2.30"));
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testDatetime() {
        long match = dateTimeToLong("2024-01-02T00:00:00Z");
        Boolean[] result = evaluate(runtimeMatch(DATETIME, new BytesRef("2024-01-02T00:00:00Z"), KEYWORD), factory -> {
            try (var builder = factory.newLongBlockBuilder(3)) {
                builder.appendLong(dateTimeToLong("2024-01-01T00:00:00Z"));
                builder.appendLong(match);
                builder.appendNull();
                return builder.build();
            }
        });
        assertArrayEquals(new Boolean[] { false, true, false }, result);
    }

    public void testDateNanos() {
        long match = dateNanosToLong("2024-01-02T00:00:00.000000001Z");
        Boolean[] result = evaluate(runtimeMatch(DATE_NANOS, new BytesRef("2024-01-02T00:00:00.000000001Z"), KEYWORD), factory -> {
            try (var builder = factory.newLongBlockBuilder(2)) {
                builder.appendLong(match);
                builder.appendLong(match + 1);
                return builder.build();
            }
        });
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testUnsignedLong() {
        // a value above Long.MAX_VALUE, so it only matches if the query and the block use the same encoding
        long match = stringToUnsignedLong("18446744073709551615");
        Boolean[] result = evaluate(runtimeMatch(UNSIGNED_LONG, new BytesRef("18446744073709551615"), KEYWORD), factory -> {
            try (var builder = factory.newLongBlockBuilder(2)) {
                builder.appendLong(stringToUnsignedLong("42"));
                builder.appendLong(match);
                return builder.build();
            }
        });
        assertArrayEquals(new Boolean[] { false, true }, result);
    }

    public void testNonTextNonLenientUnconvertibleValueThrows() {
        Match match = runtimeMatchWithOptions(LONG, new BytesRef("not_a_number"), KEYWORD, mapOptions("lenient", "false"));
        expectThrows(InvalidArgumentException.class, () -> match.toEvaluator(toEvaluator()));
    }

    public void testTextWithZeroTermsQueryUsesConstantBlock() {
        Match match = runtimeMatch(TEXT, new BytesRef("! ! !"), TEXT);
        assertThat(match.toEvaluator(toEvaluator()), instanceOf(ConstantEvaluators.CONSTANT_FALSE_FACTORY.getClass()));
    }

    public void testNonTextLenientUnconvertibleValueUsesConstantFalse() {
        Match match = runtimeMatch(LONG, new BytesRef("not_a_number"), KEYWORD);
        assertThat(match.toEvaluator(toEvaluator()), instanceOf(ConstantEvaluators.CONSTANT_FALSE_FACTORY.getClass()));
    }

    public void testNonTextLenientConvertibleStringValueMatches() {
        Boolean[] result = evaluate(runtimeMatch(LONG, new BytesRef("30"), KEYWORD), factory -> {
            try (var builder = factory.newLongBlockBuilder(2)) {
                builder.appendLong(30L);
                builder.appendLong(40L);
                return builder.build();
            }
        });
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    /**
     * {@code match(field, "! ! !", {"zero_terms_query": "none"})} produces a Lucene {@code MatchNoDocsQuery}
     * after analysis, so {@code textEvaluatorForQuery} returns the constant-false factory directly rather
     * than wrapping a per-row {@link RuntimeSearchTextWithLuceneQueryEvaluator}.
     */
    public void testTextWithZeroTermsQueryNoneAndNoTokensUsesConstantFalse() {
        Match match = runtimeMatchWithOptions(TEXT, new BytesRef("! ! !"), TEXT, mapOptions("zero_terms_query", "none"));
        assertThat(match.toEvaluator(toEvaluator()), instanceOf(ConstantEvaluators.CONSTANT_FALSE_FACTORY.getClass()));
    }

    /**
     * {@code match(field, "! ! !", {"zero_terms_query": "all"})} produces a Lucene {@code MatchAllDocsQuery}
     * after analysis, so {@code textEvaluatorForQuery} returns the constant-true factory directly rather
     * than wrapping a per-row {@link RuntimeSearchTextWithLuceneQueryEvaluator}.
     */
    public void testTextWithZeroTermsQueryAllAndNoTokensUsesConstantTrue() {
        Match match = runtimeMatchWithOptions(TEXT, new BytesRef("! ! !"), TEXT, mapOptions("zero_terms_query", "all"));
        assertThat(match.toEvaluator(toEvaluator()), instanceOf(ConstantEvaluators.CONSTANT_TRUE_FACTORY.getClass()));
    }

    /**
     * Without options, runtime {@code match} on a {@code text} field uses the optimized
     * {@link RuntimeSearchTextEvaluator.Factory} path: the query is analyzed once into terms and each row's
     * token stream is matched directly — no per-row Lucene index overhead.
     */
    public void testTextWithoutOptionsUsesOptimizedEvaluator() {
        Match match = runtimeMatch(TEXT, new BytesRef("quick fox"), KEYWORD);
        assertThat(match.toEvaluator(toEvaluator()), instanceOf(RuntimeSearchTextEvaluator.Factory.class));
    }

    /**
     * With options, runtime {@code match} on a {@code text} field falls back to
     * {@link RuntimeSearchTextWithLuceneQueryEvaluator.Factory}: a full Lucene query is built so that options
     * such as {@code fuzziness} or {@code operator} are honoured per row.
     */
    public void testTextWithOptionsUsesLuceneQueryEvaluator() {
        Match match = runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, mapOptions("operator", "AND"));
        assertThat(match.toEvaluator(toEvaluator()), instanceOf(RuntimeSearchTextWithLuceneQueryEvaluator.Factory.class));
    }

    /** Each redundant option on its own gives the same result as no options, so it keeps the token-stream path. */
    public void testRedundantOptionsUseTokenStreamEvaluator() {
        assertTokenStreamEvaluator(mapOptions(OPERATOR, OR));
        assertTokenStreamEvaluator(mapOptions(OPERATOR, "or")); // the operator is case-insensitive
        assertTokenStreamEvaluator(mapOptions(BOOST, DEFAULT_BOOST));
        assertTokenStreamEvaluator(mapOptions(ZERO_TERMS_QUERY, ZERO_TERMS_NONE));
        assertTokenStreamEvaluator(mapOptions(ANALYZER, STANDARD_ANALYZER));
        assertTokenStreamEvaluator(mapOptions(LENIENT, "true"));
        assertTokenStreamEvaluator(mapOptions(SYNONYMS_PHRASE_QUERY, "true"));
    }

    /** Redundant options together are still redundant. */
    public void testAllRedundantOptionsTogetherUseTokenStreamEvaluator() {
        assertTokenStreamEvaluator(
            mapOptions(OPERATOR, OR, ZERO_TERMS_QUERY, ZERO_TERMS_NONE, ANALYZER, STANDARD_ANALYZER, BOOST, DEFAULT_BOOST)
        );
    }

    /** Without {@code fuzziness}, the fuzzy-only options are redundant. */
    public void testFuzzyOnlyOptionsWithoutFuzzinessUseTokenStreamEvaluator() {
        assertTokenStreamEvaluator(mapOptions(PREFIX_LENGTH, "2"));
        assertTokenStreamEvaluator(mapOptions(MAX_EXPANSIONS, "10"));
        assertTokenStreamEvaluator(mapOptions(FUZZY_TRANSPOSITIONS, "false"));
        assertTokenStreamEvaluator(mapOptions(FUZZY_REWRITE, "constant_score"));
    }

    /** With {@code fuzziness}, the fuzzy-only options change the query. */
    public void testFuzzyOnlyOptionsWithFuzzinessUseLuceneQueryEvaluator() {
        assertLuceneQueryEvaluator(mapOptions(FUZZINESS, ONE_EDIT, PREFIX_LENGTH, "2"));
        assertLuceneQueryEvaluator(mapOptions(FUZZINESS, ONE_EDIT, MAX_EXPANSIONS, "10"));
        assertLuceneQueryEvaluator(mapOptions(FUZZINESS, ONE_EDIT, FUZZY_TRANSPOSITIONS, "false"));
        assertLuceneQueryEvaluator(mapOptions(FUZZINESS, ONE_EDIT, FUZZY_REWRITE, "constant_score"));
    }

    /** Options that change what is matched, or its score, keep the Lucene-query path. */
    public void testNonRedundantOptionsUseLuceneQueryEvaluator() {
        assertLuceneQueryEvaluator(mapOptions(OPERATOR, AND));
        assertLuceneQueryEvaluator(mapOptions(BOOST, OTHER_BOOST));
        assertLuceneQueryEvaluator(mapOptions(FUZZINESS, ONE_EDIT));
        assertLuceneQueryEvaluator(mapOptions(MINIMUM_SHOULD_MATCH, "2"));
        assertLuceneQueryEvaluator(mapOptions(ZERO_TERMS_QUERY, ZERO_TERMS_ALL));
        assertLuceneQueryEvaluator(mapOptions(ANALYZER, OTHER_ANALYZER));
        assertLuceneQueryEvaluator(mapOptions(LENIENT, "false"));
    }

    /** One non-redundant option keeps the Lucene-query path, whatever redundant options come with it. */
    public void testNonRedundantOptionNextToRedundantOneUsesLuceneQueryEvaluator() {
        assertLuceneQueryEvaluator(mapOptions(OPERATOR, OR, MINIMUM_SHOULD_MATCH, "2"));
        assertLuceneQueryEvaluator(mapOptions(OPERATOR, OR, BOOST, OTHER_BOOST));
        assertLuceneQueryEvaluator(mapOptions(OPERATOR, OR, FUZZINESS, ONE_EDIT));
        assertLuceneQueryEvaluator(mapOptions(OPERATOR, OR, ZERO_TERMS_QUERY, ZERO_TERMS_ALL));
        assertLuceneQueryEvaluator(mapOptions(OPERATOR, OR, ANALYZER, OTHER_ANALYZER));
        // the order of the options does not matter
        assertLuceneQueryEvaluator(mapOptions(MINIMUM_SHOULD_MATCH, "1", OPERATOR, OR));
    }

    private void assertTokenStreamEvaluator(MapExpression options) {
        Match match = runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, options);
        assertThat(options.toString(), match.toEvaluator(toEvaluator()), instanceOf(RuntimeSearchTextEvaluator.Factory.class));
    }

    private void assertLuceneQueryEvaluator(MapExpression options) {
        Match match = runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, options);
        assertThat(
            options.toString(),
            match.toEvaluator(toEvaluator()),
            instanceOf(RuntimeSearchTextWithLuceneQueryEvaluator.Factory.class)
        );
    }

    /**
     * The values the token-stream path hard-codes must equal the {@code MatchQueryBuilder} defaults. If the first
     * half fails, a {@code MatchQueryBuilder} default moved; if only the second fails, a {@code Match} rule did.
     */
    public void testRedundantOptionsMatchMatchQueryBuilderDefaults() {
        MatchQueryBuilder defaults = new MatchQueryBuilder("field", "value");
        assertThat(defaults.operator(), equalTo(Operator.OR));
        assertThat(defaults.zeroTermsQuery(), equalTo(ZeroTermsQueryOption.NONE));
        assertThat(defaults.boost(), equalTo(AbstractQueryBuilder.DEFAULT_BOOST));

        assertTrue(Match.isRedundantOption(OPERATOR, defaults.operator().name(), false, null));
        assertTrue(Match.isRedundantOption(ZERO_TERMS_QUERY, defaults.zeroTermsQuery().name(), false, null));
        assertTrue(Match.isRedundantOption(BOOST, defaults.boost(), false, null));
    }

    /**
     * {@code fuzziness}, {@code analyzer} and {@code minimum_should_match} are unset by default, so no value of them
     * equals "not set" and none is redundant, except {@code analyzer} naming the values analyzer.
     */
    public void testOptionsUnsetByDefaultAreNeverRedundant() {
        MatchQueryBuilder defaults = new MatchQueryBuilder("field", "value");
        assertNull(defaults.fuzziness());
        assertNull(defaults.analyzer());
        assertNull(defaults.minimumShouldMatch());

        assertFalse(Match.isRedundantOption(FUZZINESS, ONE_EDIT, false, null));
        assertFalse(Match.isRedundantOption(MINIMUM_SHOULD_MATCH, "1", false, null));
    }

    /**
     * Any value of the fuzzy-only options is redundant without {@code fuzziness}, so the {@code MatchQueryBuilder}
     * defaults are used only to show that, and none is redundant once {@code fuzziness} is set.
     */
    public void testFuzzyOnlyOptionsAreRedundantOnlyWithoutFuzziness() {
        MatchQueryBuilder defaults = new MatchQueryBuilder("field", "value");
        assertTrue(Match.isRedundantOption(PREFIX_LENGTH, defaults.prefixLength(), false, null));
        assertTrue(Match.isRedundantOption(MAX_EXPANSIONS, defaults.maxExpansions(), false, null));
        assertTrue(Match.isRedundantOption(FUZZY_TRANSPOSITIONS, defaults.fuzzyTranspositions(), false, null));
        assertTrue(Match.isRedundantOption(FUZZY_REWRITE, "constant_score", false, null));

        assertFalse(Match.isRedundantOption(PREFIX_LENGTH, defaults.prefixLength(), true, null));
        assertFalse(Match.isRedundantOption(MAX_EXPANSIONS, defaults.maxExpansions(), true, null));
        assertFalse(Match.isRedundantOption(FUZZY_TRANSPOSITIONS, defaults.fuzzyTranspositions(), true, null));
        assertFalse(Match.isRedundantOption(FUZZY_REWRITE, "constant_score", true, null));
    }

    /**
     * {@code lenient} is the one rule that does not follow the {@code MatchQueryBuilder} default: the builder defaults
     * to {@code false}, but a runtime {@code match} is lenient, so {@code true} is redundant and {@code false} is not.
     */
    public void testLenientIsRedundantOnlyWhenTrue() {
        MatchQueryBuilder defaults = new MatchQueryBuilder("field", "value");
        assertFalse(defaults.lenient());

        assertTrue(Match.isRedundantOption(LENIENT, true, false, null));
        assertFalse(Match.isRedundantOption(LENIENT, defaults.lenient(), false, null));
    }

    /** Any value of the synonyms option is redundant, since the overlap check already rules out token graphs. */
    public void testSynonymsPhraseQueryIsAlwaysRedundant() {
        MatchQueryBuilder defaults = new MatchQueryBuilder("field", "value");
        assertTrue(defaults.autoGenerateSynonymsPhraseQuery());

        assertTrue(Match.isRedundantOption(SYNONYMS_PHRASE_QUERY, true, false, null));
        assertTrue(Match.isRedundantOption(SYNONYMS_PHRASE_QUERY, false, false, null));
    }

    /** {@code analyzer} is redundant against the declared values analyzer; other options only with their own value. */
    public void testIsRedundantOption() {
        assertTrue(Match.isRedundantOption(ANALYZER, STANDARD_ANALYZER, false, null));
        assertTrue(Match.isRedundantOption(ANALYZER, "english", false, "english"));
        assertFalse(Match.isRedundantOption(ANALYZER, STANDARD_ANALYZER, false, "english"));
        assertFalse(Match.isRedundantOption(ANALYZER, "english", false, null));

        assertFalse(Match.isRedundantOption(OPERATOR, AND, false, null));
        assertFalse(Match.isRedundantOption(OPERATOR, "not-an-operator", false, null));
        assertFalse(Match.isRedundantOption(BOOST, 1.5f, false, null));
        assertFalse(Match.isRedundantOption(ZERO_TERMS_QUERY, ZERO_TERMS_ALL, false, null));
        assertFalse(Match.isRedundantOption(ZERO_TERMS_QUERY, "not-a-zero-terms-query", false, null));
        assertFalse(Match.isRedundantOption("not_an_option", "x", false, null));
    }

    /** An invalid option value fails the query before routing, so neither path accepts it. */
    public void testInvalidOperatorFails() {
        assertInvalidOptionFails(IllegalArgumentException.class, mapOptions(OPERATOR, INVALID_ENUM_VALUE));
    }

    public void testInvalidZeroTermsQueryFails() {
        assertInvalidOptionFails(ElasticsearchException.class, mapOptions(ZERO_TERMS_QUERY, INVALID_ENUM_VALUE));
    }

    public void testNegativeBoostFails() {
        assertInvalidOptionFails(IllegalArgumentException.class, mapOptions(BOOST, NEGATIVE_NUMBER));
    }

    /**
     * Without {@code fuzziness} this option would count as redundant, but the builder setter rejects the value
     * while the query is built, before routing.
     */
    public void testNegativePrefixLengthFails() {
        assertInvalidOptionFails(
            IllegalArgumentException.class,
            "requires prefix length to be non-negative",
            mapOptions(PREFIX_LENGTH, NEGATIVE_NUMBER)
        );
    }

    /** Same as {@link #testNegativePrefixLengthFails}, for {@code max_expansions}. */
    public void testZeroMaxExpansionsFails() {
        assertInvalidOptionFails(IllegalArgumentException.class, "requires maxExpansions to be positive", mapOptions(MAX_EXPANSIONS, ZERO));
    }

    /** {@code fuzzy_rewrite} does nothing without {@code fuzziness}, but a bad value still fails. */
    public void testInvalidFuzzyRewriteWithoutFuzzinessFails() {
        assertInvalidOptionFails(IllegalArgumentException.class, mapOptions(FUZZY_REWRITE, INVALID_FUZZY_REWRITE));
    }

    public void testInvalidFuzzyRewriteWithFuzzinessFails() {
        assertInvalidOptionFails(IllegalArgumentException.class, mapOptions(FUZZINESS, ONE_EDIT, FUZZY_REWRITE, INVALID_FUZZY_REWRITE));
    }

    /** {@code fuzziness} has no redundancy rule, so a bad value fails on the Lucene-query path. */
    public void testInvalidFuzzinessFails() {
        assertInvalidOptionFails(IllegalArgumentException.class, mapOptions(FUZZINESS, INVALID_FUZZINESS));
    }

    /** A misspelled analyzer is not the values analyzer, so it is not redundant and fails to resolve. */
    public void testUnknownAnalyzerFails() {
        assertInvalidOptionFails(InvalidArgumentException.class, mapOptions(ANALYZER, UNKNOWN_ANALYZER));
    }

    private void assertInvalidOptionFails(Class<? extends Exception> expected, MapExpression options) {
        Match match = runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, options);
        expectThrows(expected, () -> match.toEvaluator(toEvaluator()));
    }

    private void assertInvalidOptionFails(Class<? extends Exception> expected, String message, MapExpression options) {
        Match match = runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, options);
        Exception e = expectThrows(expected, () -> match.toEvaluator(toEvaluator()));
        assertThat(e.getMessage(), containsString(message));
    }

    /**
     * Redundant options must match exactly the rows that no options match, including multivalued rows. Both take the
     * token-stream path, so {@code minimum_should_match: 1}, which means OR but is not redundant, adds a Lucene-query
     * reference.
     */
    public void testTextWithRedundantOptionsMatchesLikeNoOptionsAndLucene() {
        Boolean[] expected = new Boolean[] { true, false, true };
        assertArrayEquals(expected, matchRows(runtimeMatch(TEXT, new BytesRef("quick fox"), KEYWORD)));
        assertArrayEquals(expected, matchRows(runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, mapOptions(OPERATOR, OR))));
        assertArrayEquals(
            expected,
            matchRows(runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, mapOptions(MINIMUM_SHOULD_MATCH, "1")))
        );
    }

    private Boolean[] matchRows(Match match) {
        return evaluate(match, factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("The Quick brown"));
            builder.appendBytesRef(new BytesRef("lazy dog"));
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("lazy dog"));
            builder.appendBytesRef(new BytesRef("a FOX"));
            builder.endPositionEntry();
        }));
    }

    // ---- text with options: Lucene-query evaluator path ----

    /**
     * With {@code operator: AND} every query term must appear in the value; the default OR requires only one.
     */
    public void testTextWithOperatorAndRequiresAllTerms() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, mapOptions("operator", "AND")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the quick brown fox")); // has both "quick" and "fox"
                builder.appendBytesRef(new BytesRef("the quick dog"));       // "quick" but no "fox"
                builder.appendBytesRef(new BytesRef("a cunning fox"));       // "fox" but no "quick"
            })
        );
        assertArrayEquals(new Boolean[] { true, false, false }, result);
    }

    /**
     * {@code fuzziness: 1} matches values within edit distance 1 of the query term.
     */
    public void testTextWithFuzzinessMatchesNearbyTerms() {
        // "bron" is one deletion away from "brown"
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef("bron"), KEYWORD, mapOptions("fuzziness", "1")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the quick brown fox"));
                builder.appendBytesRef(new BytesRef("the lazy dog"));
            })
        );
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    /**
     * {@code minimum_should_match: 2} requires at least two of the query terms to match.
     */
    public void testTextWithMinimumShouldMatch() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef("quick lazy fox"), KEYWORD, mapOptions("minimum_should_match", "2")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the quick brown fox")); // "quick" + "fox" = 2
                builder.appendBytesRef(new BytesRef("the lazy dog"));        // only "lazy" = 1
                builder.appendBytesRef(new BytesRef("the quick lazy cat")); // "quick" + "lazy" = 2
            })
        );
        assertArrayEquals(new Boolean[] { true, false, true }, result);
    }

    /**
     * With {@code operator: AND}, query terms spread across the values of a multivalued position still match:
     * as with an indexed multi-valued text field, all values belong to one document.
     */
    public void testTextWithOperatorAndMatchesAcrossValues() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef("quick dog"), KEYWORD, mapOptions("operator", "AND")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.beginPositionEntry();
                builder.appendBytesRef(new BytesRef("quick fox")); // "quick" here...
                builder.appendBytesRef(new BytesRef("lazy dog"));  // ..."dog" here: together they satisfy the AND
                builder.endPositionEntry();
                builder.beginPositionEntry();
                builder.appendBytesRef(new BytesRef("quick fox")); // "quick" but no value has "dog"
                builder.appendBytesRef(new BytesRef("lazy cat"));
                builder.endPositionEntry();
            })
        );
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    /**
     * {@code minimum_should_match} counts matched terms across all values of a multivalued position.
     */
    public void testTextWithMinimumShouldMatchAcrossValues() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef("quick lazy fox"), KEYWORD, mapOptions("minimum_should_match", "2")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.beginPositionEntry();
                builder.appendBytesRef(new BytesRef("the quick cat")); // "quick" = 1
                builder.appendBytesRef(new BytesRef("a lazy dog"));    // + "lazy" = 2
                builder.endPositionEntry();
                builder.beginPositionEntry();
                builder.appendBytesRef(new BytesRef("the quick cat")); // only "quick" = 1
                builder.appendBytesRef(new BytesRef("a brown dog"));
                builder.endPositionEntry();
            })
        );
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    /**
     * {@code zero_terms_query: none} returns no results when the query analyzes to zero tokens (the default).
     */
    public void testTextWithZeroTermsQueryNoneMatchesNothing() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef(""), KEYWORD, mapOptions("zero_terms_query", "none")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the quick brown fox"));
                builder.appendBytesRef(new BytesRef("the lazy dog"));
            })
        );
        assertArrayEquals(new Boolean[] { false, false }, result);
    }

    /**
     * {@code zero_terms_query: all} returns all rows when the query analyzes to zero tokens.
     */
    public void testTextWithZeroTermsQueryAllMatchesEverything() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef(""), KEYWORD, mapOptions("zero_terms_query", "all")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the quick brown fox"));
                builder.appendBytesRef(new BytesRef("the lazy dog"));
            })
        );
        assertArrayEquals(new Boolean[] { true, true }, result);
    }

    /**
     * {@code fuzzy_transpositions: true} (the default) counts adjacent-character swaps as a single edit,
     * so "brwon" (r↔w transposed) matches "brown" within fuzziness 1.
     */
    public void testTextWithFuzzyTranspositionsEnabled() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef("brwon"), KEYWORD, mapOptions("fuzziness", "1", "fuzzy_transpositions", "true")),
            factory -> bytesRefBlock(factory, builder -> builder.appendBytesRef(new BytesRef("the quick brown fox")))
        );
        assertArrayEquals(new Boolean[] { true }, result);
    }

    /**
     * {@code fuzzy_transpositions: false} does not treat adjacent-character swaps as a single edit,
     * so "brwon" requires more than 1 edit to reach "brown" and does not match.
     */
    public void testTextWithFuzzyTranspositionsDisabled() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef("brwon"), KEYWORD, mapOptions("fuzziness", "1", "fuzzy_transpositions", "false")),
            factory -> bytesRefBlock(factory, builder -> builder.appendBytesRef(new BytesRef("the quick brown fox")))
        );
        assertArrayEquals(new Boolean[] { false }, result);
    }

    /**
     * {@code prefix_length: 1} keeps the first character fixed; "bron" still matches "brown" because they share
     * the initial "b" and the remaining distance is within fuzziness 1.
     */
    public void testTextWithPrefixLengthStillMatches() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef("bron"), KEYWORD, mapOptions("fuzziness", "1", "prefix_length", "1")),
            factory -> bytesRefBlock(factory, builder -> builder.appendBytesRef(new BytesRef("the quick brown fox")))
        );
        assertArrayEquals(new Boolean[] { true }, result);
    }

    /**
     * {@code prefix_length: 3} locks the first three characters; "bron" and "brown" share only "bro" (3 chars),
     * so the constraint is satisfied and fuzziness 1 covers the remaining difference.
     */
    public void testTextWithPrefixLengthExcludesNonMatchingPrefix() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(
                TEXT,
                new BytesRef("froq"),  // starts with "fro", not "bro"
                KEYWORD,
                mapOptions("fuzziness", "1", "prefix_length", "3")
            ),
            factory -> bytesRefBlock(factory, builder -> builder.appendBytesRef(new BytesRef("the quick brown fox")))
        );
        assertArrayEquals(new Boolean[] { false }, result);
    }

    public void testTextWithWhitespaceAnalyzerIsCaseSensitive() {
        // The whitespace analyzer does not lowercase, unlike the standard analyzer. Declared for the values through
        // TO_TEXT and (redundantly) for the query through the option, matching is case-sensitive on both sides.
        Boolean[] result = evaluate(
            runtimeMatchOnToText("whitespace", "Fox", mapOptions("analyzer", "whitespace")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the Fox jumped"));
                builder.appendBytesRef(new BytesRef("the fox jumped"));
            })
        );
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testTextWithKeywordAnalyzerMatchesWholeValueOnly() {
        // The keyword analyzer emits the whole value as a single token.
        Boolean[] result = evaluate(
            runtimeMatchOnToText("keyword", "brown fox", mapOptions("analyzer", "keyword")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("brown fox"));
                builder.appendBytesRef(new BytesRef("a brown fox"));
            })
        );
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testTextWithAnalyzerAndOperatorCombined() {
        Boolean[] result = evaluate(
            runtimeMatchOnToText("whitespace", "Quick Fox", mapOptions("analyzer", "whitespace", "operator", "AND")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("Quick brown Fox"));
                builder.appendBytesRef(new BytesRef("quick brown fox"));
                builder.appendBytesRef(new BytesRef("Quick brown dog"));
            })
        );
        assertArrayEquals(new Boolean[] { true, false, false }, result);
    }

    // ---- split analyzers: TO_TEXT declares how values are analyzed; match's analyzer option covers the query string only,
    // defaulting to the values analyzer — parity with an indexed field's analyzer/search_analyzer ----

    public void testTextValuesAnalyzerFromToText() {
        // whitespace declared on TO_TEXT applies to values AND (by default) the query: case-sensitive on both sides
        Boolean[] result = evaluate(runtimeMatchOnToText("whitespace", "Fox", null), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("the Fox jumped"));
            builder.appendBytesRef(new BytesRef("the fox jumped"));
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testTextValuesAnalyzerFromReferenceAttribute() {
        // the EVAL form: the reference carries the values analyzer declared by to_text
        Boolean[] result = evaluate(runtimeMatchOnAnalyzedReference(), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("the Fox jumped"));
            builder.appendBytesRef(new BytesRef("the fox jumped"));
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    /**
     * https://github.com/elastic/elasticsearch/issues/159265: {@code match(to_text(keyword_field), "benign")}
     * written inline, directly over a real single-typed mapped {@code keyword} field, must match case-insensitively
     * — the same standard-analyzer semantics {@link #testTextValuesAnalyzerFromToText} pins for a non-indexed
     * reference. Before the fix, the field's presence as a genuine {@link FieldAttribute} made
     * {@link Match#isRuntimeSearch()} return {@code false}, so this case never reached the runtime evaluator at all
     * and instead got pushed down as a plain (exact, case-sensitive) match on the raw keyword field.
     */
    public void testTextValuesAnalyzerFromToTextOverIndexedField() {
        Boolean[] result = evaluate(runtimeMatchOnToTextOverIndexedField("benign"), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("Benign"));
            builder.appendBytesRef(new BytesRef("Other"));
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    /**
     * Mirror-image bug of {@link #testTextValuesAnalyzerFromToTextOverIndexedField}:
     * {@code match(to_string(text_field), "benign")} written inline, directly over a real single-typed mapped
     * {@code text} field, must match exactly and case-sensitively - the value must equal the query in full,
     * not merely share an analyzed token with it. Before the fix, the field's presence as a genuine
     * {@link FieldAttribute} made {@link Match#isRuntimeSearch()} return {@code false}, so this was pushed
     * down as a plain (analyzed) match on the raw text field, which over-matches: substrings and
     * case-differing values incorrectly match too.
     */
    public void testKeywordExactSemanticsFromToStringOverIndexedField() {
        Boolean[] result = evaluate(runtimeMatchOnToStringOverIndexedField("benign"), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("Benign")); // case differs from the query: must not match
            builder.appendBytesRef(new BytesRef("This is Benign")); // query is only a substring: must not match
            builder.appendBytesRef(new BytesRef("benign")); // exact match: must match
        }));
        assertArrayEquals(new Boolean[] { false, false, true }, result);
    }

    public void testScoreTextValuesAnalyzerFromReferenceAttribute() {
        Double[] result = score(runtimeMatchOnAnalyzedReference(), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("the Fox jumped"));
            builder.appendBytesRef(new BytesRef("the fox jumped"));
        }));
        assertArrayEquals(new Double[] { 1.0, 0.0 }, result);
    }

    public void testTextMatchAnalyzerAppliesToQueryStringOnly() {
        // match's whitespace analyzer keeps the query's "Fox" uppercase, while the values stay standard-analyzed
        // (lowercased): the case-mismatched query no longer matches anything
        Boolean[] result = evaluate(
            runtimeMatchOnToText(null, "Fox", mapOptions("analyzer", "whitespace")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the Fox jumped"));
                builder.appendBytesRef(new BytesRef("the fox jumped"));
            })
        );
        assertArrayEquals(new Boolean[] { false, false }, result);
        // and a lowercase query term matches the standard-analyzed values regardless of their original case
        result = evaluate(
            runtimeMatchOnToText(null, "fox", mapOptions("analyzer", "whitespace")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the FOX jumped"));
                builder.appendBytesRef(new BytesRef("the fox jumped"));
            })
        );
        assertArrayEquals(new Boolean[] { true, true }, result);
    }

    public void testTextMatchAnalyzerOverridesQuerySideOfValuesAnalyzer() {
        // values are whitespace-analyzed (case kept); match's standard query analyzer lowercases "FOX" to "fox",
        // like search_analyzer overriding the query side on an indexed field
        Boolean[] result = evaluate(
            runtimeMatchOnToText("whitespace", "FOX", mapOptions("analyzer", "standard")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("fox jumped"));
                builder.appendBytesRef(new BytesRef("Fox jumped"));
            })
        );
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testScoreTextValuesAnalyzerFromToText() {
        Double[] result = score(runtimeMatchOnToText("whitespace", "Fox", null), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("the Fox jumped"));
            builder.appendBytesRef(new BytesRef("the fox jumped"));
        }));
        assertArrayEquals(new Double[] { 1.0, 0.0 }, result);
    }

    // ---- scoring: runtime match contributes boost x matched-query-term count to _score ----

    public void testScoreTextSingleTerm() {
        Double[] result = score(runtimeMatch(TEXT, new BytesRef("fox"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("This is a brown fox"));
            builder.appendBytesRef(new BytesRef("nothing here"));
        }));
        assertArrayEquals(new Double[] { 1.0, 0.0 }, result);
    }

    public void testScoreTextCountsMatchedTerms() {
        Double[] result = score(runtimeMatch(TEXT, new BytesRef("fox dog"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("a brown fox"));
            builder.appendBytesRef(new BytesRef("fox and dog"));
            builder.appendBytesRef(new BytesRef("nothing here"));
        }));
        assertArrayEquals(new Double[] { 1.0, 2.0, 0.0 }, result);
    }

    /**
     * A query term repeated N times weighs N.
     */
    public void testScoreTextDuplicateQueryTerms() {
        Double[] result = score(runtimeMatch(TEXT, new BytesRef("fox fox"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("a fox"));
            builder.appendBytesRef(new BytesRef("nothing here"));
        }));
        assertArrayEquals(new Double[] { 2.0, 0.0 }, result);
    }

    public void testScoreTextRepeatedValueTermCountedOnce() {
        Double[] result = score(runtimeMatch(TEXT, new BytesRef("fox"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("fox fox fox"));
        }));
        assertArrayEquals(new Double[] { 1.0 }, result);
    }

    /**
     * All values of a multivalued position form one document: matched terms are the union across values, and a term
     * found in several values only counts once.
     */
    public void testScoreTextMultiValueUnionAndDedup() {
        Double[] result = score(runtimeMatch(TEXT, new BytesRef("fox dog"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("quick fox"));
            builder.appendBytesRef(new BytesRef("lazy dog"));
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("fox a"));
            builder.appendBytesRef(new BytesRef("fox b"));
            builder.endPositionEntry();
        }));
        assertArrayEquals(new Double[] { 2.0, 1.0 }, result);
    }

    public void testScoreTextNullAndEmptyValues() {
        Double[] result = score(runtimeMatch(TEXT, new BytesRef("fox"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendNull();
            builder.appendBytesRef(new BytesRef(""));
        }));
        assertArrayEquals(new Double[] { 0.0, 0.0 }, result);
    }

    public void testScoreTextIsAnalyzed() {
        Double[] result = score(runtimeMatch(TEXT, new BytesRef("brown"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("a Brown fox"));
        }));
        assertArrayEquals(new Double[] { 1.0 }, result);
    }

    public void testScoreTextZeroQueryTerms() {
        Double[] result = score(runtimeMatch(TEXT, new BytesRef("! ! !"), TEXT), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("a brown fox"));
        }));
        assertArrayEquals(new Double[] { 0.0 }, result);
    }

    public void testScoreTextWithOperatorAnd() {
        Double[] result = score(
            runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, mapOptions("operator", "AND")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the quick brown fox"));
                builder.appendBytesRef(new BytesRef("the quick dog"));
            })
        );
        assertArrayEquals(new Double[] { 2.0, 0.0 }, result);
    }

    public void testScoreTextWithBoost() {
        Double[] result = score(
            runtimeMatchWithOptions(TEXT, new BytesRef("fox"), KEYWORD, mapOptions("boost", "2.0")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("a fox"));
                builder.appendBytesRef(new BytesRef("nothing here"));
            })
        );
        assertArrayEquals(new Double[] { 2.0, 0.0 }, result);
    }

    public void testScoreTextWithOperatorAndBoost() {
        Double[] result = score(
            runtimeMatchWithOptions(TEXT, new BytesRef("fox dog"), KEYWORD, mapOptions("operator", "AND", "boost", "1.5")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("fox and dog"));
            })
        );
        assertArrayEquals(new Double[] { 3.0 }, result);
    }

    public void testScoreTextWithMinimumShouldMatch() {
        Double[] result = score(
            runtimeMatchWithOptions(TEXT, new BytesRef("quick lazy fox"), KEYWORD, mapOptions("minimum_should_match", "2")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the quick brown fox"));
                builder.appendBytesRef(new BytesRef("the lazy dog"));
            })
        );
        assertArrayEquals(new Double[] { 2.0, 0.0 }, result);
    }

    public void testScoreTextWithAnalyzer() {
        Double[] result = score(
            runtimeMatchOnToText("whitespace", "Fox", mapOptions("analyzer", "whitespace")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the Fox jumped"));
                builder.appendBytesRef(new BytesRef("the fox jumped"));
            })
        );
        assertArrayEquals(new Double[] { 1.0, 0.0 }, result);
    }

    public void testScoreTextWithZeroTermsQuery() {
        Double[] all = score(
            runtimeMatchWithOptions(TEXT, new BytesRef(""), KEYWORD, mapOptions("zero_terms_query", "all")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("a fox"));
                builder.appendBytesRef(new BytesRef("nothing here"));
            })
        );
        assertArrayEquals(new Double[] { 1.0, 1.0 }, all);

        Double[] none = score(
            runtimeMatchWithOptions(TEXT, new BytesRef(""), KEYWORD, mapOptions("zero_terms_query", "none")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("a fox"));
                builder.appendBytesRef(new BytesRef("nothing here"));
            })
        );
        assertArrayEquals(new Double[] { 0.0, 0.0 }, none);
    }

    /**
     * A boosted match-all (zero_terms_query: all) rewrites to a BoostQuery and takes the generic Lucene-query
     * scoring path rather than the constant-score shortcut.
     */
    public void testScoreTextWithZeroTermsQueryAllAndBoost() {
        Double[] result = score(
            runtimeMatchWithOptions(TEXT, new BytesRef(""), KEYWORD, mapOptions("zero_terms_query", "all", "boost", "3.0")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("anything"));
            })
        );
        assertArrayEquals(new Double[] { 3.0 }, result);
    }

    public void testScoreTextWithFuzziness() {
        // FuzzyQuery scales the boost by edit distance
        Double[] result = score(
            runtimeMatchWithOptions(TEXT, new BytesRef("bron"), KEYWORD, mapOptions("fuzziness", "1")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("the quick brown fox"));
                builder.appendBytesRef(new BytesRef("the lazy dog"));
            })
        );
        assertThat(result[0], greaterThan(0.0));
        assertEquals(0.0, result[1], 0.0);
    }

    public void testScoreTextMultiValueSpanningAnd() {
        Double[] result = score(
            runtimeMatchWithOptions(TEXT, new BytesRef("quick dog"), KEYWORD, mapOptions("operator", "AND")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.beginPositionEntry();
                builder.appendBytesRef(new BytesRef("quick fox"));
                builder.appendBytesRef(new BytesRef("lazy dog"));
                builder.endPositionEntry();
            })
        );
        assertArrayEquals(new Double[] { 2.0 }, result);
    }

    /**
     * The token-stream scorer (no options) and the Lucene-query scorer (options) must agree: the default operator
     * is OR, so making it explicit must not change any score, including for duplicate query terms and multivalues.
     */
    public void testScoreTextConsistentAcrossScorerImplementations() {
        for (String query : new String[] { "fox dog", "fox fox" }) {
            Function<BlockFactory, Block> data = factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("a brown fox"));
                builder.appendBytesRef(new BytesRef("fox and dog"));
                builder.appendBytesRef(new BytesRef("nothing here"));
                builder.beginPositionEntry();
                builder.appendBytesRef(new BytesRef("quick fox"));
                builder.appendBytesRef(new BytesRef("lazy dog"));
                builder.endPositionEntry();
                builder.appendNull();
            });
            Double[] withoutOptions = score(runtimeMatch(TEXT, new BytesRef(query), KEYWORD), data);
            Double[] withOrOption = score(runtimeMatchWithOptions(TEXT, new BytesRef(query), KEYWORD, mapOptions("operator", "OR")), data);
            assertArrayEquals("query [" + query + "]", withoutOptions, withOrOption);
        }
    }

    /**
     * Redundant options take the token-stream scorer, so comparing them with no options would compare it to itself.
     * {@code minimum_should_match: 1} means OR but is not redundant, so it forces the Lucene-query scorer and is an
     * independent reference.
     */
    public void testScoreTextRedundantOptionsAgreeWithLuceneScorer() {
        assertRedundantOptionsScoreLikeLuceneScorer("fox dog");
        assertRedundantOptionsScoreLikeLuceneScorer("fox fox");
        assertRedundantOptionsScoreLikeLuceneScorer("fox dog cat");
    }

    private void assertRedundantOptionsScoreLikeLuceneScorer(String query) {
        Function<BlockFactory, Block> rows = factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("a brown fox"));
            builder.appendBytesRef(new BytesRef("fox and dog"));
            builder.appendBytesRef(new BytesRef("nothing here"));
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("quick fox"));
            builder.appendBytesRef(new BytesRef("lazy dog"));
            builder.endPositionEntry();
            builder.appendNull();
        });
        String message = "query [" + query + "]";
        Double[] lucene = scoreWith(query, mapOptions(MINIMUM_SHOULD_MATCH, "1"), rows);
        assertArrayEquals(message, lucene, scoreWith(query, mapOptions(OPERATOR, OR), rows));
        assertArrayEquals(message, lucene, scoreWith(query, mapOptions(BOOST, DEFAULT_BOOST), rows));
        assertArrayEquals(message, lucene, scoreWith(query, mapOptions(ANALYZER, STANDARD_ANALYZER), rows));
    }

    private Double[] scoreWith(String query, MapExpression options, Function<BlockFactory, Block> rows) {
        return score(runtimeMatchWithOptions(TEXT, new BytesRef(query), KEYWORD, options), rows);
    }

    /**
     * A values analyzer that drops stop words leaves a position gap in the query ({@code "quick the fox"}). With
     * {@code OR} the Lucene query is still one optional term query per term, so redundant options keep the
     * token-stream path.
     */
    public void testTextRedundantOptionsWithStopWordGapUseTokenStreamEvaluator() {
        Match match = runtimeMatchOnToText(STOP_ANALYZER, QUERY_WITH_STOP_WORD, mapOptions(OPERATOR, OR));
        assertThat(match.toEvaluator(toEvaluator()), instanceOf(RuntimeSearchTextEvaluator.Factory.class));
    }

    /** A gap is not a token graph, so the synonyms option, to either value, keeps the token-stream path too. */
    public void testTextSynonymsPhraseQueryOptionWithStopWordGapUsesTokenStreamEvaluator() {
        assertTokenStreamEvaluatorWithStopWordGap(mapOptions(SYNONYMS_PHRASE_QUERY, "true"));
        assertTokenStreamEvaluatorWithStopWordGap(mapOptions(SYNONYMS_PHRASE_QUERY, "false"));
    }

    private void assertTokenStreamEvaluatorWithStopWordGap(MapExpression options) {
        Match match = runtimeMatchOnToText(STOP_ANALYZER, QUERY_WITH_STOP_WORD, options);
        assertThat(options.toString(), match.toEvaluator(toEvaluator()), instanceOf(RuntimeSearchTextEvaluator.Factory.class));
    }

    /**
     * A query with a stop-word gap matches and scores the same on the token-stream path ({@code operator: OR}) as on
     * the Lucene-query path ({@code minimum_should_match: 1}, which means OR but is not redundant).
     */
    public void testTextWithStopWordGapMatchesAndScoresLikeLucene() {
        Function<BlockFactory, Block> rows = factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("a quick dog"));
            builder.appendBytesRef(new BytesRef("the fox and the quick cat"));
            builder.appendBytesRef(new BytesRef("the lazy dog"));
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("lazy dog"));
            builder.appendBytesRef(new BytesRef("a fox"));
            builder.endPositionEntry();
            builder.appendNull();
        });
        Match tokenStream = runtimeMatchOnToText(STOP_ANALYZER, QUERY_WITH_STOP_WORD, mapOptions(OPERATOR, OR));
        Match lucene = runtimeMatchOnToText(STOP_ANALYZER, QUERY_WITH_STOP_WORD, mapOptions(MINIMUM_SHOULD_MATCH, "1"));
        assertThat(tokenStream.toEvaluator(toEvaluator()), instanceOf(RuntimeSearchTextEvaluator.Factory.class));
        assertThat(lucene.toEvaluator(toEvaluator()), instanceOf(RuntimeSearchTextWithLuceneQueryEvaluator.Factory.class));
        assertArrayEquals(new Boolean[] { true, true, false, true, false }, evaluate(tokenStream, rows));
        assertArrayEquals(evaluate(lucene, rows), evaluate(tokenStream, rows));
        assertArrayEquals(score(lucene, rows), score(tokenStream, rows));
    }

    /**
     * A query made only of stop words has no terms left. With {@code zero_terms_query: none}, the default, both paths
     * match nothing: the token-stream path ({@code operator: OR}) and the Lucene-query path
     * ({@code minimum_should_match: 1}) give the same rows and scores. Only {@code zero_terms_query: all}, which is
     * not redundant, matches every row.
     */
    public void testTextWithOnlyStopWordsMatchesNothingLikeLucene() {
        Function<BlockFactory, Block> rows = factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("the brown fox"));
            builder.appendBytesRef(new BytesRef("is it"));
            builder.appendNull();
        });
        Match noOptions = runtimeMatchOnToText(STOP_ANALYZER, QUERY_OF_STOP_WORDS, null);
        Match tokenStream = runtimeMatchOnToText(STOP_ANALYZER, QUERY_OF_STOP_WORDS, mapOptions(OPERATOR, OR));
        Match lucene = runtimeMatchOnToText(STOP_ANALYZER, QUERY_OF_STOP_WORDS, mapOptions(MINIMUM_SHOULD_MATCH, "1"));
        Match zeroTermsAll = runtimeMatchOnToText(STOP_ANALYZER, QUERY_OF_STOP_WORDS, mapOptions(ZERO_TERMS_QUERY, ZERO_TERMS_ALL));
        Boolean[] expected = new Boolean[] { false, false, false };
        assertArrayEquals(expected, evaluate(noOptions, rows));
        assertArrayEquals(expected, evaluate(tokenStream, rows));
        assertArrayEquals(expected, evaluate(lucene, rows));
        assertArrayEquals(score(lucene, rows), score(tokenStream, rows));
        assertThat(zeroTermsAll.toEvaluator(toEvaluator()), instanceOf(ConstantEvaluators.CONSTANT_TRUE_FACTORY.getClass()));
    }

    /**
     * A multi-word synonym has a different shape from a stop word: the synonym's tokens overlap at one position
     * instead of leaving a gap. {@code "ny"} analyzes to {@code ny}, {@code new}, {@code york}, with {@code new} at
     * the position of {@code ny}. Redundant options, and the synonyms option with either value, must keep the
     * Lucene-query path, which turns the overlap into a phrase query.
     */
    public void testTextMultiWordSynonymsKeepLuceneEvaluator() throws IOException {
        try (Analyzer synonyms = multiWordSynonymAnalyzer()) {
            assertLuceneQueryEvaluatorWithMultiWordSynonym(synonyms, mapOptions(OPERATOR, OR));
            assertLuceneQueryEvaluatorWithMultiWordSynonym(synonyms, mapOptions(SYNONYMS_PHRASE_QUERY, "true"));
            assertLuceneQueryEvaluatorWithMultiWordSynonym(synonyms, mapOptions(SYNONYMS_PHRASE_QUERY, "false"));
        }
    }

    /** The same values analyzer keeps the token-stream path for a query that holds no synonym. */
    public void testTextWithSynonymAnalyzerButNoSynonymInQueryUsesTokenStreamEvaluator() throws IOException {
        try (Analyzer synonyms = multiWordSynonymAnalyzer()) {
            Match match = runtimeMatchOnToText(SYNONYMS_ANALYZER, "quick fox", mapOptions(OPERATOR, OR));
            assertThat(match.toEvaluator(toEvaluatorWith(synonyms)), instanceOf(RuntimeSearchTextEvaluator.Factory.class));
        }
    }

    private void assertLuceneQueryEvaluatorWithMultiWordSynonym(Analyzer synonyms, MapExpression options) {
        Match match = runtimeMatchOnToText(SYNONYMS_ANALYZER, "ny", options);
        assertThat(
            options.toString(),
            match.toEvaluator(toEvaluatorWith(synonyms)),
            instanceOf(RuntimeSearchTextWithLuceneQueryEvaluator.Factory.class)
        );
    }

    /** An analyzer that expands {@code ny} to {@code new york} and keeps the original token. */
    private static Analyzer multiWordSynonymAnalyzer() throws IOException {
        SynonymMap.Builder builder = new SynonymMap.Builder();
        builder.add(new CharsRef("ny"), SynonymMap.Builder.join(new String[] { "new", "york" }, new CharsRefBuilder()), true);
        SynonymMap map = builder.build();
        return new Analyzer() {
            @Override
            protected TokenStreamComponents createComponents(String fieldName) {
                Tokenizer tokenizer = new StandardTokenizer();
                return new TokenStreamComponents(tokenizer, new SynonymGraphFilter(tokenizer, map, true));
            }
        };
    }

    /** The test {@code ToEvaluator}, resolving the {@link #SYNONYMS_ANALYZER} name to {@code analyzer}. */
    private static EvaluatorMapper.ToEvaluator toEvaluatorWith(Analyzer analyzer) {
        EvaluatorMapper.ToEvaluator base = toEvaluator();
        return new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                return base.apply(expression);
            }

            @Override
            public FoldContext foldCtx() {
                return base.foldCtx();
            }

            @Override
            public Analyzer getAnalyzer(String name) {
                return name.equals(SYNONYMS_ANALYZER) ? analyzer : base.getAnalyzer(name);
            }
        };
    }

    /** The scorer makes its own routing decision, so it is checked on its own, not only through the scores it gives. */
    public void testScoreTextWithoutOptionsUsesTokenStreamScorer() {
        assertThat(
            scorer(runtimeMatch(TEXT, new BytesRef("quick fox"), KEYWORD)),
            instanceOf(MatchScoreTokenStreamEvaluator.Factory.class)
        );
    }

    /** Redundant options keep the token-stream scorer. */
    public void testScoreTextWithRedundantOptionsUsesTokenStreamScorer() {
        assertTokenStreamScorer(mapOptions(OPERATOR, OR));
        assertTokenStreamScorer(mapOptions(BOOST, DEFAULT_BOOST));
        assertTokenStreamScorer(mapOptions(ANALYZER, STANDARD_ANALYZER));
        assertTokenStreamScorer(
            mapOptions(OPERATOR, OR, ZERO_TERMS_QUERY, ZERO_TERMS_NONE, ANALYZER, STANDARD_ANALYZER, BOOST, DEFAULT_BOOST)
        );
    }

    /** One non-redundant option sends the scorer to the Lucene-query path, whatever redundant options come with it. */
    public void testScoreTextWithNonRedundantOptionsUsesLuceneQueryScorer() {
        assertLuceneQueryScorer(mapOptions(OPERATOR, AND));
        assertLuceneQueryScorer(mapOptions(BOOST, OTHER_BOOST));
        assertLuceneQueryScorer(mapOptions(MINIMUM_SHOULD_MATCH, "1"));
        assertLuceneQueryScorer(mapOptions(OPERATOR, OR, BOOST, OTHER_BOOST));
    }

    private void assertTokenStreamScorer(MapExpression options) {
        Match match = runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, options);
        assertThat(options.toString(), scorer(match), instanceOf(MatchScoreTokenStreamEvaluator.Factory.class));
    }

    private void assertLuceneQueryScorer(MapExpression options) {
        Match match = runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), KEYWORD, options);
        assertThat(options.toString(), scorer(match), instanceOf(RuntimeSearchScoreLuceneQueryEvaluator.Factory.class));
    }

    /** Same overlap test as the evaluator: a stop-word gap keeps the token-stream scorer. */
    public void testScoreTextRedundantOptionsWithStopWordGapUseTokenStreamScorer() {
        Match match = runtimeMatchOnToText(STOP_ANALYZER, QUERY_WITH_STOP_WORD, mapOptions(OPERATOR, OR));
        assertThat(scorer(match), instanceOf(MatchScoreTokenStreamEvaluator.Factory.class));
    }

    private ExpressionEvaluator.Factory scorer(Match match) {
        return ScoreMapper.toScorer(match, EmptyIndexedByShardId.instance(), toEvaluator());
    }

    public void testScoreKeywordExact() {
        Double[] result = score(runtimeMatch(KEYWORD, new BytesRef("hello"), KEYWORD), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("hello"));
            builder.appendBytesRef(new BytesRef("Hello"));
        }));
        assertArrayEquals(new Double[] { 1.0, 0.0 }, result);
    }

    public void testScoreInteger() {
        Double[] result = score(runtimeMatch(INTEGER, 7, INTEGER), factory -> {
            try (var builder = factory.newIntBlockBuilder(2)) {
                builder.appendInt(7);
                builder.appendInt(8);
                return builder.build();
            }
        });
        assertArrayEquals(new Double[] { 1.0, 0.0 }, result);
    }

    /**
     * The options-path {@link org.apache.lucene.index.memory.MemoryIndex} is allocated per evaluator (via a
     * {@code THREAD_LOCAL}-scoped {@code @Fixed}) and reset per row: terms from an earlier row — or an earlier page
     * of the same evaluator — must not leak into later ones.
     */
    public void testMemoryIndexIsResetBetweenRowsAndPages() {
        Match match = runtimeMatchWithOptions(TEXT, new BytesRef("quick dog"), KEYWORD, mapOptions("operator", "AND"));
        DriverContext context = driverContext();
        try (ExpressionEvaluator evaluator = match.toEvaluator(toEvaluator()).get(context)) {
            // If the first row's terms leaked, they would satisfy the AND for every row after it.
            assertPage(evaluator, context, builder -> {
                builder.appendBytesRef(new BytesRef("quick dog"));
                builder.appendBytesRef(new BytesRef("quick fox"));
            }, new Boolean[] { true, false });
            // A later page through the same evaluator reuses the same MemoryIndex.
            assertPage(evaluator, context, builder -> builder.appendBytesRef(new BytesRef("lazy dog")), new Boolean[] { false });
        }
    }

    private static void assertPage(
        ExpressionEvaluator evaluator,
        DriverContext context,
        Consumer<BytesRefBlock.Builder> build,
        Boolean[] expected
    ) {
        Page page = new Page(bytesRefBlock(context.blockFactory(), build));
        try (BooleanBlock result = (BooleanBlock) evaluator.eval(page)) {
            Boolean[] out = new Boolean[result.getPositionCount()];
            for (int p = 0; p < out.length; p++) {
                out[p] = result.isNull(p) ? null : result.getBoolean(result.getFirstValueIndex(p));
            }
            assertArrayEquals(expected, out);
        } finally {
            page.releaseBlocks();
        }
    }

    /**
     * The {@code bytes_ref} evaluator uses a per-evaluator scratch {@link BytesRef} (created per {@link DriverContext}
     * via a {@code THREAD_LOCAL}-scoped {@code @Fixed}). Many threads sharing one factory must each get an independent
     * scratch, so concurrent evaluation cannot corrupt the comparison. Run the same match on many threads and check
     * every result.
     */
    public void testScratchIsThreadSafe() {
        Match match = runtimeMatch(KEYWORD, new BytesRef("needle"), KEYWORD);
        ExpressionEvaluator.Factory factory = match.toEvaluator(toEvaluator());

        runInParallel(64, task -> {
            boolean expectMatch = (task & 1) == 0;
            DriverContext context = driverContext();
            Block field = bytesRefBlock(
                context.blockFactory(),
                builder -> builder.appendBytesRef(new BytesRef(expectMatch ? "needle" : "haystack"))
            );
            try (ExpressionEvaluator evaluator = factory.get(context)) {
                Page page = new Page(field);
                try (BooleanBlock result = (BooleanBlock) evaluator.eval(page)) {
                    assertEquals("task " + task, expectMatch, result.getBoolean(0));
                } finally {
                    page.releaseBlocks();
                }
            }
        });
    }

    /**
     * Each value is read for the query's terms before it is analyzed, so these cover what that read must not drop:
     * a term spelled in another case, a value holding a byte outside ASCII, a value of a row whose others spell
     * nothing, and an analyzer whose tokens are not the whole value.
     */
    public void testAValueSpellingTheTermInAnotherCaseAnswers() {
        Boolean[] result = evaluate(runtimeMatch(TEXT, new BytesRef("quick"), TEXT), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("The QUICK brown fox"));
            builder.appendBytesRef(new BytesRef("nothing of the sort"));
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testAValueOutsideAsciiAnswers() {
        Boolean[] result = evaluate(runtimeMatch(TEXT, new BytesRef("na\u00efve"), TEXT), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("a na\u00efve answer"));
            builder.appendBytesRef(new BytesRef("a plain one"));
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    public void testARowAnswersOnAValueItsOthersDoNotSpell() {
        Boolean[] result = evaluate(runtimeMatch(TEXT, new BytesRef("fox"), TEXT), factory -> bytesRefBlock(factory, builder -> {
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("nothing here"));
            builder.appendBytesRef(new BytesRef("a brown fox"));
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("nothing here"));
            builder.appendBytesRef(new BytesRef("nor there"));
            builder.endPositionEntry();
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    /**
     * Under the keyword analyzer the whole value is one token, so a value spelling the query somewhere inside it is
     * kept by the read and then answered no by analyzing it, as it was before.
     */
    public void testAValueSpellingTheTermIsStillAnsweredByItsTokens() {
        Boolean[] result = evaluate(runtimeMatchOnToText("keyword", "brown fox", null), factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("brown fox"));
            builder.appendBytesRef(new BytesRef("a brown fox here"));
        }));
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    /**
     * All of a row's values are one document, so a conjunction is answered by values spelling its terms between
     * them. Reading the values for those terms must keep such a row, which reading each value on its own would not.
     */
    public void testAConjunctionIsAnsweredAcrossARowsValues() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), TEXT, mapOptions("operator", "AND")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.beginPositionEntry();
                builder.appendBytesRef(new BytesRef("the quick one"));
                builder.appendBytesRef(new BytesRef("a brown fox"));
                builder.endPositionEntry();
                builder.beginPositionEntry();
                builder.appendBytesRef(new BytesRef("the quick one"));
                builder.appendBytesRef(new BytesRef("a brown bear"));
                builder.endPositionEntry();
                builder.appendBytesRef(new BytesRef("nothing of the sort"));
            })
        );
        assertArrayEquals(new Boolean[] { true, false, false }, result);
    }

    public void testAConjunctionSpelledInAnotherCaseAnswers() {
        Boolean[] result = evaluate(
            runtimeMatchWithOptions(TEXT, new BytesRef("quick fox"), TEXT, mapOptions("operator", "AND")),
            factory -> bytesRefBlock(factory, builder -> {
                builder.appendBytesRef(new BytesRef("The QUICK brown FOX"));
                builder.appendBytesRef(new BytesRef("the quick brown bear"));
            })
        );
        assertArrayEquals(new Boolean[] { true, false }, result);
    }

    /**
     * {@code operator: AND} with a {@code minimum_should_match} asks for optional clauses a conjunction does not
     * have, which nothing answers, as an indexed field answers it. Holding the terms must not answer it either.
     */
    public void testAConjunctionAskingForOptionalClausesItLacksMatchesNothing() {
        Match match = runtimeMatchWithOptions(
            TEXT,
            new BytesRef("cat dog"),
            TEXT,
            mapOptions("operator", "AND", "minimum_should_match", "1")
        );
        Function<BlockFactory, Block> data = factory -> bytesRefBlock(factory, builder -> {
            builder.appendBytesRef(new BytesRef("cat dog"));
            builder.appendBytesRef(new BytesRef("Cat dog"));
            builder.appendBytesRef(new BytesRef("a bird"));
        });
        assertArrayEquals(new Boolean[] { false, false, false }, evaluate(match, data));
        assertArrayEquals(new Double[] { 0.0, 0.0, 0.0 }, score(match, data));
    }

    /**
     * The read of each value's bytes held to the scorer, which analyzes every row and reads none of them: a row
     * matches exactly where it scores. Values, queries and options are drawn at random over every analyzer whose
     * values are read, with the rows a block can hold.
     */
    public void testMatchingAgreesWithScoring() {
        final String[] analyzers = { "standard", "simple", "stop", "whitespace", "keyword" };
        int matched = 0;
        for (int iteration = 0; iteration < 300; iteration++) {
            final String valuesAnalyzer = randomBoolean() ? null : randomFrom(analyzers);
            final String query = randomRuntimeText(1, 4);
            final List<String> options = new ArrayList<>();
            if (randomBoolean()) {
                options.addAll(List.of("analyzer", randomFrom(analyzers)));
            }
            if (randomBoolean()) {
                options.addAll(List.of("operator", randomFrom("AND", "OR")));
            }
            if (randomBoolean()) {
                options.addAll(List.of("minimum_should_match", randomFrom("1", "2", "3", "50%", "-1")));
            }
            final Match match = runtimeMatchOnToText(
                valuesAnalyzer,
                query,
                options.isEmpty() ? null : mapOptions(options.toArray(String[]::new))
            );
            final List<List<String>> rows = new ArrayList<>();
            for (int row = between(1, 6); row > 0; row--) {
                final List<String> values = new ArrayList<>();
                // No values is a null row, and an empty string is a value of no tokens.
                for (int value = randomFrom(0, 1, 1, 1, 2, 3); value > 0; value--) {
                    values.add(randomBoolean() && randomBoolean() ? "" : randomRuntimeText(0, 8));
                }
                rows.add(values);
            }
            final Function<BlockFactory, Block> data = factory -> bytesRefBlock(factory, builder -> {
                for (List<String> values : rows) {
                    if (values.isEmpty()) {
                        builder.appendNull();
                    } else if (values.size() == 1) {
                        builder.appendBytesRef(new BytesRef(values.get(0)));
                    } else {
                        builder.beginPositionEntry();
                        for (String value : values) {
                            builder.appendBytesRef(new BytesRef(value));
                        }
                        builder.endPositionEntry();
                    }
                }
            });
            final Boolean[] matches = evaluate(match, data);
            final Double[] scores = score(match, data);
            for (int p = 0; p < rows.size(); p++) {
                final boolean scored = scores[p] != null && scores[p] > 0;
                assertEquals(
                    "match [" + query + "] " + options + " over " + rows.get(p) + " analyzed by " + valuesAnalyzer,
                    scored,
                    Boolean.TRUE.equals(matches[p])
                );
                if (scored) {
                    matched++;
                }
            }
        }
        assertThat("no row ever matched, so the comparison proved nothing", matched, greaterThan(50));
    }

    /**
     * Text of a few words, drawn so that the read of a value meets what it must tell apart: another case, a word
     * inside a longer one, a digit or an underscore running a word on, the punctuation that can join two words, a
     * control character a folded compare takes for a digit, a run longer than the longest token, and text outside
     * ASCII.
     */
    private static String randomRuntimeText(int minWords, int maxWords) {
        final StringBuilder text = new StringBuilder();
        for (int word = between(minWords, maxWords); word > 0; word--) {
            if (text.isEmpty() == false) {
                text.append(randomFrom(" ", " ", ", ", ".", "'", "_", "-", "\u0011", "\t"));
            }
            text.append(switch (between(0, 9)) {
                case 0 -> "x".repeat(between(250, 258)) + "cat";
                case 1 -> randomFrom("catalog", "bobcat", "cat5", "_cat", "c\u0011t");
                case 2 -> randomFrom("café", "naïve", "Kat", "東京");
                default -> randomFrom("cat", "Cat", "CAT", "dog", "Dog", "the", "k9", "11", "a", "fox");
            });
        }
        return text.toString();
    }
}
