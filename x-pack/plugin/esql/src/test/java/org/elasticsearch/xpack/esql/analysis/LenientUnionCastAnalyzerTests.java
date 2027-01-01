/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.MissingEsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.SurrogateExpression;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ConvertFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.session.IndexResolver;
import org.hamcrest.Matcher;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.fieldCapabilitiesIndexResponse;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.fieldResponseMap;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.mergedResolution;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * A cast of a field mapped to several types is lenient on the types it doesn't convert: the field is {@code null} in the indices that
 * map them, and the query warns about it. Below {@link ConvertFunction#LENIENT_CAST} the query fails with the error it always had.
 * Each test runs at the current version and at a random older one.
 */
public class LenientUnionCastAnalyzerTests extends AnalyzerTestCase {

    public LenientUnionCastAnalyzerTests(VersionMode versionMode) {
        super(versionMode);
    }

    private boolean lenient() {
        return minimumVersion.supports(ConvertFunction.LENIENT_CAST);
    }

    /**
     * {@code value} is mapped as {@code type1} in {@code foo}, and as {@code type2} in {@code bar}.
     */
    private TestAnalyzer analyzerWithUnion(String type1, String type2) {
        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap("value", type1)),
                fieldCapabilitiesIndexResponse("bar", fieldResponseMap("value", type2))
            ),
            List.of()
        );
        // The fields are resolved as the nodes of the version would, which keep the types they don't support only from some version.
        IndexResolution resolution = IndexResolver.mergedMappings(
            "foo,bar",
            false,
            new IndexResolver.FieldsInfo(caps, minimumVersion, false, false, false, false, true, true, true, null, true),
            false,
            IndexResolver.DO_NOT_GROUP
        );
        return analyzer().addIndex(resolution).stripErrorPrefix(true);
    }

    /**
     * A type ES|QL doesn't support is a type of the union that the cast doesn't convert: the field is null for it, and the warning
     * names the type as the index has it. Below {@link ConvertFunction#LENIENT_CAST} the field is unsupported, as ever.
     */
    public void testUnsupportedTypeOfTheUnion() {
        TestAnalyzer analyzer = analyzerWithUnion("long", "rank_feature");
        String query = "FROM foo, bar | EVAL x = value::keyword | KEEP x | LIMIT 1";
        if (lenient() == false) {
            analyzer.error(query, containsString("Cannot use field [value] with unsupported type [rank_feature]"));
            return;
        }
        LogicalPlan plan = analyzer.query(query);
        assertTrue(plan.resolved());
        assertThat(plan.output().getLast().dataType(), equalTo(DataType.KEYWORD));
        assertWarnings(warning("rank_feature", "bar", "KEYWORD"));
    }

    /**
     * A field with an unsupported type is as unsupported as it was when it wasn't kept, with the same message, if it isn't cast.
     */
    public void testUnsupportedTypeOfTheUnionWithoutCast() {
        analyzerWithUnion("long", "rank_feature").error(
            "FROM foo, bar | EVAL x = value + 1 | LIMIT 1",
            containsString("Cannot use field [value] with unsupported type [rank_feature]")
        );
        analyzerWithUnion("rank_feature", "long").error(
            "FROM foo, bar | KEEP value | EVAL x = value + 1 | LIMIT 1",
            containsString("Cannot use field [value] with unsupported type [rank_feature]")
        );
    }

    /**
     * An unsupported type is not one of the types of the field that {@code TO_GAUGE} leaves alone.
     */
    public void testUnsupportedTypeOfTheUnionToGaugeStaysStrict() {
        analyzerWithUnion("long", "rank_feature").error(
            "FROM foo, bar | EVAL x = TO_GAUGE(value) | LIMIT 1",
            containsString("Cannot use field [value] with unsupported type [rank_feature]")
        );
    }

    /**
     * The same unsupported type in every index is not a union: it's a field of an unsupported type, which a cast makes null (see
     * {@link LenientUnsupportedCastAnalyzerTests}) when every node supports it, and which fails as it always did otherwise.
     */
    public void testEveryTypeUnsupported() {
        TestAnalyzer analyzer = analyzerWithUnion("rank_feature", "rank_feature");
        String query = "FROM foo, bar | EVAL x = value::keyword | LIMIT 1";
        if (lenient() == false) {
            analyzer.error(query, containsString("Cannot use field [value] with unsupported type [rank_feature]"));
            return;
        }
        LogicalPlan plan = analyzer.query(query);
        assertTrue(plan.resolved());
        assertWarnings("[value] of type [rank_feature] cannot be converted to [KEYWORD] and will be null.");
    }

    /**
     * With a base, {@code TO_LONG} and {@code TO_INTEGER} only parse strings, so they aren't lenient on the types of a union: a union
     * of keyword and text keeps the base, and any other type of the union is an error, as it is when every node has the lenient casts.
     */
    public void testConversionWithBaseStaysStrict() {
        for (String function : List.of("TO_LONG", "TO_INTEGER")) {
            String query = "FROM foo, bar | EVAL x = " + function + "(value, 16) | KEEP x | LIMIT 1";

            LogicalPlan plan = analyzerWithUnion("keyword", "text").query(query);
            assertTrue(plan.resolved());
            assertThat(plan.output().getLast().dataType(), equalTo(function.equals("TO_LONG") ? DataType.LONG : DataType.INTEGER));

            analyzerWithUnion("keyword", "long").error(query, ambiguous());
            analyzerWithUnion("keyword", "rank_feature").error(
                query,
                containsString("Cannot use field [value] with unsupported type [rank_feature]")
            );
        }
    }

    private static Matcher<String> ambiguous() {
        return containsString("Cannot use field [value] due to ambiguities being mapped as [2] incompatible types");
    }

    /**
     * The warning of a field whose type in {@code index} the cast doesn't convert.
     */
    private static String warning(String type, String index, String target) {
        return "Field [value] of type ["
            + type
            + "] in ["
            + index
            + "] cannot be converted to ["
            + target
            + "] and will be null in those indices.";
    }

    public void testTypeTheCastDoesNotAccept() {
        TestAnalyzer analyzer = analyzerWithUnion("ip", "keyword");
        String query = "FROM foo, bar | EVAL x = value::long | KEEP x | LIMIT 1";
        if (lenient() == false) {
            analyzer.error(query, ambiguous());
            return;
        }
        LogicalPlan plan = analyzer.query(query);
        assertTrue(plan.resolved());
        assertThat(plan.output().getLast().dataType(), equalTo(DataType.LONG));
        assertWarnings(warning("ip", "foo", "LONG"));
    }

    /**
     * The small numerics (short, byte, float, half_float) are widened when loaded, so a cast that doesn't accept them is lenient on
     * them too.
     */
    public void testSmallNumericTypeTheCastDoesNotAccept() {
        for (String type : List.of("short", "byte", "float", "half_float")) {
            TestAnalyzer analyzer = analyzerWithUnion(type, "keyword");
            String query = "FROM foo, bar | EVAL x = value::ip | KEEP x | LIMIT 1";
            if (lenient() == false) {
                analyzer.error(query, ambiguous());
                continue;
            }
            LogicalPlan plan = analyzer.query(query);
            assertTrue(plan.resolved());
            assertThat(plan.output().getLast().dataType(), equalTo(DataType.IP));
            assertWarnings(warning(type, "foo", "IP"));
        }
    }

    public void testEveryTypeTheCastDoesNotAccept() {
        TestAnalyzer analyzer = analyzerWithUnion("ip", "boolean");
        String query = "FROM foo, bar | EVAL x = TO_DATETIME(value) | KEEP x | LIMIT 1";
        if (lenient() == false) {
            analyzer.error(query, ambiguous());
            return;
        }
        LogicalPlan plan = analyzer.query(query);
        assertTrue(plan.resolved());
        assertThat(plan.output().getLast().dataType(), equalTo(DataType.DATETIME));
        assertWarnings(warning("ip", "foo", "DATETIME"), warning("boolean", "bar", "DATETIME"));
    }

    public void testSurrogateConversionOfTypeItDoesNotAccept() {
        TestAnalyzer analyzer = analyzerWithUnion("ip", "keyword");
        String query = "FROM foo, bar | EVAL x = TO_INTEGER(value) | KEEP x | LIMIT 1";
        if (lenient() == false) {
            analyzer.error(query, ambiguous());
            return;
        }
        assertTrue(analyzer.query(query).resolved());
        assertWarnings(warning("ip", "foo", "INTEGER"));
    }

    /**
     * The legs that don't convert are conversions over the type they have: the field can be read from the type it has in each index.
     */
    public void testLegsOfAUnionAreAConversionPerType() {
        if (lenient() == false) {
            return;
        }
        LogicalPlan plan = analyzerWithUnion("ip", "keyword").query("FROM foo, bar | EVAL x = value::long | LIMIT 1");
        List<UnionTypeEsField> unions = new ArrayList<>();
        plan.forEachDown(p -> p.forEachExpression(FieldAttribute.class, fa -> {
            if (fa.field() instanceof UnionTypeEsField union) {
                unions.add(union);
            }
        }));
        assertFalse("expected the union field in the plan", unions.isEmpty());
        for (UnionTypeEsField union : unions) {
            assertThat(union.getConversionExpressions().size(), equalTo(2));
        }
        assertWarnings(warning("ip", "foo", "LONG"));
    }

    /**
     * The per-type conversions of a union are sent to the data nodes, and surrogates like {@code TO_LONG} and {@code TO_IP} can't be
     * serialized, so they are replaced also for the type the conversion doesn't accept, which is unsupported here.
     */
    public void testSurrogateConversionsOfUnsupportedTypeAreSubstituted() {
        if (lenient() == false) {
            return;
        }
        for (String[] conversion : new String[][] {
            { "TO_LONG(value)", "LONG" },
            { "TO_INTEGER(value)", "INTEGER" },
            { "TO_IP(value)", "IP" },
            { "TO_IP(value, {\"leading_zeros\": \"octal\"})", "IP" } }) {
            LogicalPlan plan = analyzerWithUnion("keyword", "rank_feature").query(
                "FROM foo, bar | EVAL x = " + conversion[0] + " | KEEP x | LIMIT 1"
            );
            List<UnionTypeEsField> unions = new ArrayList<>();
            plan.forEachDown(p -> p.forEachExpression(FieldAttribute.class, fa -> {
                if (fa.field() instanceof UnionTypeEsField union) {
                    unions.add(union);
                }
            }));
            assertFalse("expected the union field in the plan for " + conversion[0], unions.isEmpty());
            for (UnionTypeEsField union : unions) {
                assertThat(union.getConversionExpressions().size(), equalTo(2));
                for (Expression expression : union.getConversionExpressions()) {
                    assertThat(expression.toString(), expression, not(instanceOf(SurrogateExpression.class)));
                }
            }
            assertWarnings(warning("rank_feature", "bar", conversion[1]));
        }
    }

    /**
     * A cast of a cast of the union converts the types the inner cast accepts, and only the inner cast warns: the outer one reads
     * the result of the inner one, which has a single type. The outer cast is to {@code keyword}, which every type converts to, so the
     * null of the inner cast is the only reason for a null.
     */
    public void testChainedCasts() {
        TestAnalyzer analyzer = analyzerWithUnion("ip", "keyword");
        String chained = "FROM foo, bar | EVAL x = value::long::keyword | KEEP x | LIMIT 1";
        String functions = "FROM foo, bar | EVAL x = TO_STRING(TO_LONG(value)) | KEEP x | LIMIT 1";
        if (lenient() == false) {
            analyzer.error(chained, ambiguous());
            analyzer.error(functions, ambiguous());
            return;
        }
        for (String query : List.of(chained, functions)) {
            LogicalPlan plan = analyzer.query(query);
            assertTrue(plan.resolved());
            assertThat(plan.output().getLast().dataType(), equalTo(DataType.KEYWORD));
            assertWarnings(warning("ip", "foo", "LONG"));
        }

        // The inner cast of a union with an unsupported type
        LogicalPlan plan = analyzerWithUnion("long", "rank_feature").query(
            "FROM foo, bar | EVAL x = value::keyword::long | KEEP x | LIMIT 1"
        );
        assertTrue(plan.resolved());
        assertThat(plan.output().getLast().dataType(), equalTo(DataType.LONG));
        assertWarnings(warning("rank_feature", "bar", "KEYWORD"));
    }

    public void testNoWarningWhenEveryTypeConverts() {
        TestAnalyzer analyzer = analyzerWithUnion("keyword", "long");
        assertTrue(analyzer.query("FROM foo, bar | EVAL x = value::long | KEEP x | LIMIT 1").resolved());
        assertTrue(analyzer.query("FROM foo, bar | EVAL x = value::keyword | KEEP x | LIMIT 1").resolved());
    }

    /**
     * A conversion that is null for a type, and needs the type of its input or a constant, is still an error.
     */
    public void testConversionsThatStayStrict() {
        TestAnalyzer analyzer = analyzerWithUnion("ip", "keyword");
        analyzer.error("FROM foo, bar | EVAL x = TO_GAUGE(value) | LIMIT 1", ambiguous());
        analyzer.error("FROM foo, bar | EVAL x = TO_COUNTER(value) | LIMIT 1", ambiguous());
        analyzer.error("FROM foo, bar | EVAL x = TO_LONG(value, 16) | LIMIT 1", ambiguous());
        analyzer.error("FROM foo, bar | EVAL x = TO_INTEGER(value, 16) | LIMIT 1", ambiguous());
        analyzer.error("FROM foo, bar | EVAL x = TO_DATEPERIOD(value) | LIMIT 1", containsString("must be a constant"));
    }

    /**
     * Only the types the cast converts are lenient: other arguments are still checked.
     */
    public void testOptionsAreStillChecked() {
        // TO_IP doesn't accept a long: without lenient casts that union is rejected before the options are checked
        analyzerWithUnion(lenient() ? "long" : "ip", "keyword").error(
            "FROM foo, bar | EVAL x = TO_IP(value, {\"unknown\": \"x\"}) | LIMIT 1",
            containsString("Invalid option [unknown]")
        );
        if (lenient() == false) {
            return;
        }
        // No type of the union is one TO_IP converts, so every leg is null, but the options are still invalid
        for (String[] types : new String[][] { { "long", "boolean" }, { "rank_feature", "long" }, { "rank_feature", "boolean" } }) {
            analyzerWithUnion(types[0], types[1]).error(
                "FROM foo, bar | EVAL x = TO_IP(value, {\"unknown\": \"x\"}) | LIMIT 1",
                containsString("Invalid option [unknown]")
            );
        }
        // The same options are valid for the types TO_IP does convert
        for (String type : List.of("long", "rank_feature")) {
            LogicalPlan plan = analyzerWithUnion(type, "keyword").query(
                "FROM foo, bar | EVAL x = TO_IP(value, {\"leading_zeros\": \"octal\"}) | KEEP x | LIMIT 1"
            );
            assertTrue(plan.resolved());
            assertThat(plan.output().getLast().dataType(), equalTo(DataType.IP));
            assertWarnings(warning(type, "foo", "IP"));
        }
    }

    /**
     * {@code IS NOT NULL} of a cast is searched with {@code exists} on the field only if the cast has the values of the field. When
     * the cast is {@code null} for a type of the union, its rows have the field but not the value, so they can't be found that way.
     */
    public void testIsNotNullOfCastThatIsNullForATypeIsNotPushedDown() {
        assumeTrue("the cast is lenient", lenient());
        assertThat(
            isNotNullPushdown(analyzerWithUnion("ip", "keyword"), "FROM foo, bar | WHERE value::double IS NOT NULL | KEEP value | LIMIT 1"),
            equalTo(TranslationAware.Translatable.NO)
        );
        assertWarnings(warning("ip", "foo", "DOUBLE"));
        assertThat(
            isNotNullPushdown(
                analyzerWithUnion("long", "double"),
                "FROM foo, bar | WHERE value::double IS NOT NULL | KEEP value | LIMIT 1"
            ),
            equalTo(TranslationAware.Translatable.YES)
        );
    }

    private static TranslationAware.Translatable isNotNullPushdown(TestAnalyzer analyzer, String query) {
        List<Filter> filters = analyzer.query(query).collect(Filter.class);
        assertThat(filters, hasSize(1));
        return as(filters.getFirst().condition(), IsNotNull.class).translatable(LucenePushdownPredicates.DEFAULT);
    }

    /**
     * A field with an unsupported type in some indices is {@code null} where nothing casts it, so {@code DEDUP} doesn't compare it,
     * also when it merges subqueries, one of which only reads the indices with the unsupported type.
     */
    public void testDedupIgnoresFieldWithUnsupportedTypeInSomeIndices() {
        for (String from : List.of("FROM foo, bar", "FROM (FROM bar), (FROM foo, bar)", "FROM (FROM foo, bar), (FROM bar)")) {
            FieldCapabilitiesResponse bar = new FieldCapabilitiesResponse(
                List.of(fieldCapabilitiesIndexResponse("bar", fieldResponseMap("value", "ip_range"))),
                List.of()
            );
            LogicalPlan plan = analyzerWithUnion("keyword", "ip_range").addIndex("bar", mergedResolution("bar", bar))
                .query(from + " | DEDUP | LIMIT 1");
            List<Dedup> dedups = plan.collect(Dedup.class);
            assertThat(dedups, hasSize(1));
            assertThat(dedups.getFirst().keys(), empty());
        }
    }

    /**
     * {@code DEDUP} doesn't compare a column with an unsupported type, so a cast after it can't read the values below it.
     */
    public void testCastAfterDedupDoesNotReadTheValuesBelowIt() {
        for (String from : List.of("FROM foo, bar", "FROM (FROM foo, bar), (FROM foo, bar)", "FROM (FROM bar), (FROM foo, bar)")) {
            FieldCapabilitiesResponse bar = new FieldCapabilitiesResponse(
                List.of(fieldCapabilitiesIndexResponse("bar", fieldResponseMap("value", "ip_range"))),
                List.of()
            );
            TestAnalyzer analyzer = analyzerWithUnion("keyword", "ip_range").addIndex("bar", mergedResolution("bar", bar));
            String query = from + " | DEDUP | EVAL y = value::keyword | LIMIT 1";
            if (lenient() == false) {
                analyzer.error(query, containsString("Cannot use field [value] with unsupported type [ip_range]"));
                continue;
            }
            List<Eval> evals = analyzer.query(query).collect(Eval.class);
            assertThat(evals, hasSize(1));
            ToString cast = as(evals.getFirst().fields().getFirst().child(), ToString.class);
            assertThat(as(cast.field(), FieldAttribute.class).field(), instanceOf(MissingEsField.class));
            assertWarnings(
                "DEDUP returns null for [value], which has type [ip_range] in some indices; cast it before DEDUP to keep its values."
            );
        }
    }

    /**
     * {@code FORK} doesn't push conversions into its branches, so a cast after it can't read the values of a field that is
     * unsupported in some indices: it fails rather than returning {@code null} where the index has a value.
     */
    public void testCastAfterForkOfFieldUnsupportedInSomeIndicesFails() {
        for (String after : List.of(
            "EVAL y = value::keyword",
            "KEEP value | EVAL y = value::keyword",
            "RENAME value AS v | EVAL y = v::keyword",
            "DEDUP | EVAL y = value::keyword"
        )) {
            analyzerWithUnion("keyword", "ip_range").error(
                "FROM foo, bar | FORK (WHERE true) (WHERE true) | " + after + " | LIMIT 1",
                containsString("with unsupported type [ip_range]")
            );
        }
    }

    /**
     * A {@code KEEP *} below a {@code DEDUP} is only expanded once what is below it resolves, so the columns of the {@code DEDUP} are
     * not known until then.
     */
    public void testKeepStarBeforeDedupOfFieldUnsupportedInSomeIndices() {
        TestAnalyzer analyzer = analyzerWithUnion("keyword", "ip_range");
        analyzer.statement("SET unmapped_fields=\"nullify\"; FROM foo, bar | EVAL x = nope | KEEP * | DEDUP | LIMIT 1");
        analyzer.statementError("FROM foo, bar | EVAL x = nope | KEEP * | DEDUP | LIMIT 1", containsString("Unknown column [nope]"));
    }

    /** A cast of a column of a union of subqueries is copied into the branches, and warns once, about the column. */
    public void testCastOfUnsupportedColumnOfSubqueriesWarnsOnce() {
        FieldCapabilitiesResponse baz = new FieldCapabilitiesResponse(
            List.of(fieldCapabilitiesIndexResponse("baz", fieldResponseMap("value", "rank_feature"))),
            List.of()
        );
        FieldCapabilitiesResponse other = new FieldCapabilitiesResponse(
            List.of(fieldCapabilitiesIndexResponse("other", fieldResponseMap("k", "keyword"))),
            List.of()
        );
        TestAnalyzer analyzer = analyzer().addIndex("baz", mergedResolution("baz", baz))
            .addIndex("other", mergedResolution("other", other))
            .stripErrorPrefix(true);
        String query = "FROM (FROM other), (FROM baz) | EVAL y = value::keyword | LIMIT 1";
        if (lenient() == false) {
            analyzer.error(query, containsString("Cannot use field [value] with unsupported type [rank_feature]"));
            return;
        }
        analyzer.query(query);
        assertWarnings("[value] of type [rank_feature] cannot be converted to [KEYWORD] and will be null.");
    }

    /**
     * Under {@code unmapped_fields="load"}, a cast of a field that is unsupported in some indices and unmapped in others loads the
     * values of the unmapped ones. Without a cast, the field and its sub-fields are unsupported, as ever.
     */
    public void testUnsupportedTypeAndUnmappedUnderLoad() {
        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap(Map.of("value", "rank_feature", "value.raw", "keyword"))),
                fieldCapabilitiesIndexResponse("bar", fieldResponseMap("other", "keyword")),
                // An object is not the field: this index doesn't map it
                fieldCapabilitiesIndexResponse("baz", fieldResponseMap("value", "object"))
            ),
            List.of()
        );
        IndexResolution resolution = IndexResolver.mergedMappings(
            "foo,bar",
            false,
            new IndexResolver.FieldsInfo(caps, minimumVersion, false, false, false, false, true, true, true, null, true),
            true,
            IndexResolver.DO_NOT_GROUP
        );
        TestAnalyzer analyzer = analyzer().addIndex(resolution).stripErrorPrefix(true);
        String load = "SET unmapped_fields=\"load\"; FROM foo, bar";

        LogicalPlan kept = analyzer.statement(load + " | KEEP value | LIMIT 1");
        assertThat(kept.output().getFirst().dataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(as(kept.output().getFirst(), UnsupportedAttribute.class).originalTypes(), equalTo(List.of("rank_feature")));
        analyzer.statementError(load + " | EVAL x = value + 1 | LIMIT 1", containsString("with unsupported type [rank_feature]"));

        analyzer.statementError(load + " | EVAL x = value.raw + 1 | LIMIT 1", containsString("Cannot use field [value.raw]"));

        if (lenient() == false) {
            analyzer.statementError(load + " | EVAL x = value::keyword | LIMIT 1", containsString("with unsupported type [rank_feature]"));
            return;
        }
        // FORK doesn't push casts into its branches, so returning null would lose the values of the indices that don't map it
        analyzer.statementError(
            load + " | FORK (WHERE true) (WHERE true) | EVAL x = value::keyword | LIMIT 1",
            containsString("with unsupported type [rank_feature]")
        );
        LogicalPlan plan = analyzer.statement(load + " | EVAL x = value::keyword | KEEP x | LIMIT 1");
        assertThat(plan.output().getLast().dataType(), equalTo(DataType.KEYWORD));
        List<FieldAttribute> loaded = new ArrayList<>();
        plan.forEachDown(p -> p.forEachExpression(FieldAttribute.class, fa -> {
            if (fa.field() instanceof UnionTypeEsField union && union.getUnmappedConversionExpression() != null) {
                loaded.add(fa);
            }
        }));
        assertThat(loaded, not(empty()));
        assertWarnings("Field [value] of type [rank_feature] in [foo] cannot be converted to [KEYWORD] and will be null in those indices.");
    }

    /**
     * {@code TO_TEXT} with an analyzer isn't allowed on an index-mapped field, also when the field's union was resolved before the
     * cast comes, as a union of dates or a type that is unmapped in some index is.
     */
    public void testAnalyzerIsStillRejectedOfAUnionResolvedBeforeTheCast() {
        assumeTrue("the cast is lenient", lenient());
        String cast = " | EVAL x = TO_TEXT(value, {\"analyzer\": \"whitespace\"}) | LIMIT 1";
        Matcher<String> rejected = containsString("[analyzer] option is not supported for [TO_TEXT] on index-mapped field [value]");
        analyzerWithUnion("date", "date_nanos").error("FROM foo, bar" + cast, rejected);

        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap("value", "ip")),
                fieldCapabilitiesIndexResponse("bar", fieldResponseMap("other", "keyword"))
            ),
            List.of()
        );
        analyzer().addIndex("foo,bar", mergedResolution("foo,bar", caps, true))
            .statementError("SET unmapped_fields=\"load\"; FROM foo, bar" + cast, rejected);
    }

    /**
     * A union of {@code date} and {@code date_nanos} is resolved before the cast comes: the cast of it is lenient too, but it checks
     * the other arguments in the same way.
     */
    public void testOptionsAreStillCheckedOfAUnionOfDates() {
        assumeTrue("the cast is lenient", lenient());
        analyzerWithUnion("date", "date_nanos").error(
            "FROM foo, bar | EVAL x = TO_IP(value, {\"unknown\": \"x\"}) | LIMIT 1",
            containsString("Invalid option [unknown]")
        );
    }
}
