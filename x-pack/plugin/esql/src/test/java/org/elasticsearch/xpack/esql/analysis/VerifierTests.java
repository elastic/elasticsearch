/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedTimestamp;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DataTypeConverter;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedTsField;
import org.elasticsearch.xpack.esql.core.type.KeywordEsField;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.expression.function.MapParam;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DimensionValues;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Kql;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.expression.function.vector.VectorSimilarityMetric;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.hamcrest.Matcher;

import java.lang.reflect.Constructor;
import java.lang.reflect.Parameter;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.assumeHighlightImplicitQueryAndFieldsEnabled;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.Analyzer.ESQL_LOOKUP_JOIN_FULL_TEXT_FUNCTION;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.EMBEDDING_INFERENCE_ID;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.TEXT_EMBEDDING_INFERENCE_ID;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.englishFallbackWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.mappingAnalyzerFallbackWarning;
import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.COUNTER_DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.COUNTER_INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.COUNTER_LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.FLOAT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOHASH;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOHEX;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOTILE;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.VERSION;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.matchesRegex;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

//@TestLogging(value = "org.elasticsearch.xpack.esql:TRACE,org.elasticsearch.compute:TRACE", reason = "debug")
/**
 * Parses a plan, builds an AST for it, runs logical analysis and post analysis verification.
 * So if we don't error out in the process, post analysis verification passed
 * Use this class if you want to test post analysis verification
 * and especially if you expect to get a VerificationException
 */
public class VerifierTests extends AnalyzerTestCase {

    public VerifierTests(VersionMode versionMode) {
        super(versionMode);
    }

    private final List<String> TIME_DURATIONS = List.of("millisecond", "second", "minute", "hour");
    private final List<String> DATE_PERIODS = List.of("day", "week", "month", "year");
    private final List<DataType> SORTABLE_TYPES = List.of(
        BOOLEAN,
        DOUBLE,
        DATE_NANOS,
        DATETIME,
        INTEGER,
        IP,
        KEYWORD,
        LONG,
        UNSIGNED_LONG,
        VERSION
    );
    private final List<DataType> UNSORTABLE_TYPES = EsqlCapabilities.Cap.SPATIAL_GRID_TYPES.isEnabled()
        ? List.of(CARTESIAN_POINT, CARTESIAN_SHAPE, GEO_POINT, GEO_SHAPE, GEOHASH, GEOTILE, GEOHEX)
        : List.of(CARTESIAN_POINT, CARTESIAN_SHAPE, GEO_POINT, GEO_SHAPE);

    public void testIncompatibleTypesInMathOperation() {
        defaultAnalyzer().error(
            "row a = 1, b = 2, c = \"xxx\" | eval y = a + c",
            equalTo(
                "1:40: second argument of [a + c] must be [date_nanos, datetime, numeric or dense_vector], found value [c] type [keyword]"
            )
        );
        defaultAnalyzer().error(
            "row a = 1, b = 2, c = \"xxx\" | eval y = a - c",
            equalTo(
                "1:40: second argument of [a - c] must be [date_nanos, datetime, numeric or dense_vector], found value [c] type [keyword]"
            )
        );
    }

    public void testEnrichOnByteLongConflictedMatchField() {
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put("byte", Set.of("test1"));
        typesToIndices.put("long", Set.of("test2"));

        Map<String, EsField> mapping = Map.of("multi_typed_int", new InvalidMappedField("multi_typed_int", typesToIndices));
        TestAnalyzer analyzer = analyzer().addIndex("test*", IndexResolution.valid(EsIndexGenerator.esIndex("test*", mapping)))
            .addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "ages_policy", "age_range", "ages", "mapping-ages.json")
            .stripErrorPrefix(true);

        analyzer.error(
            "from test* | enrich ages_policy on multi_typed_int",
            equalTo(
                "1:36: Cannot use field [multi_typed_int] due to ambiguities being mapped as [2] incompatible types:"
                    + " [byte] in [test1], [long] in [test2]"
            )
        );
    }

    public void testEnrichOnDateNanosConflictedMatchField() {
        EsField field = new InvalidMappedField("multi_typed_date", Map.of("date", Set.of("test1"), "date_nanos", Set.of("test2")));
        Map<String, EsField> mapping = Map.of("multi_typed_date", field);
        TestAnalyzer analyzer = analyzer().addIndex("test*", IndexResolution.valid(EsIndexGenerator.esIndex("test*", mapping)))
            .addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "decades_policy", "date_range", "decades", "mapping-decades.json")
            .stripErrorPrefix(true);

        analyzer.error(
            "from test* | enrich decades_policy on multi_typed_date",
            equalTo(
                "1:39: Unsupported type [date_nanos] for enrich matching field [multi_typed_date];"
                    + " only [keyword, text, ip, long, integer, float, double, datetime] allowed for type [range]"
            )
        );
    }

    /**
     * Resolving a union type replaces the conversion with per-type conversions, so its other arguments, like the options of
     * {@code TO_IP}, are validated instead of being dropped.
     */
    public void testUnionTypeConversionValidatesOtherArguments() {
        EsField ipOrKeyword = new InvalidMappedField("ip_or_keyword", Map.of("ip", Set.of("test1"), "keyword", Set.of("test2")));
        TestAnalyzer analyzer = analyzer().addIndex(
            "test*",
            IndexResolution.valid(EsIndexGenerator.esIndex("test*", Map.of("ip_or_keyword", ipOrKeyword)))
        ).stripErrorPrefix(true);

        analyzer.error(
            "from test* | eval x = to_ip(ip_or_keyword, {\"unknown\": \"x\"})",
            containsString("Invalid option [unknown] in [to_ip(ip_or_keyword, {\"unknown\": \"x\"})], expected one of [leading_zeros]")
        );
        analyzer.error(
            "from test* | eval x = to_ip(ip_or_keyword, {\"leading_zeros\": \"bad\"})",
            containsString("Illegal leading_zeros [bad]")
        );
        analyzer.query("from test* | eval x = to_ip(ip_or_keyword, {\"leading_zeros\": \"octal\"})");
    }

    /**
     * The options of a {@code TO_IP} over another conversion of a union type, like {@code ip_or_keyword::keyword}, are kept and
     * validated, instead of being dropped when the inner conversion is resolved.
     */
    public void testUnionTypeConversionOfConversionValidatesOtherArguments() {
        EsField ipOrKeyword = new InvalidMappedField("ip_or_keyword", Map.of("ip", Set.of("test1"), "keyword", Set.of("test2")));
        TestAnalyzer analyzer = analyzer().addIndex(
            "test*",
            IndexResolution.valid(EsIndexGenerator.esIndex("test*", Map.of("ip_or_keyword", ipOrKeyword)))
        ).stripErrorPrefix(true);

        analyzer.error(
            "from test* | eval x = to_ip(ip_or_keyword::keyword, {\"unknown\": \"x\"})",
            containsString(
                "Invalid option [unknown] in [to_ip(ip_or_keyword::keyword, {\"unknown\": \"x\"})], expected one of [leading_zeros]"
            )
        );
        analyzer.error(
            "from test* | eval x = to_ip(ip_or_keyword::keyword, {\"leading_zeros\": \"bad\"})",
            containsString("Illegal leading_zeros [bad]")
        );
        analyzer.query("from test* | eval x = to_ip(ip_or_keyword::keyword, {\"leading_zeros\": \"octal\"})");
    }

    /**
     * An argument of a conversion of a union type that doesn't resolve, like an unknown column as the base, is reported as such,
     * instead of a generic error on the field.
     */
    public void testUnionTypeConversionWithUnknownColumnInOtherArguments() {
        EsField keywordOrText = new InvalidMappedField("hex", Map.of("keyword", Set.of("test1"), "text", Set.of("test2")));
        TestAnalyzer analyzer = analyzer().addIndex(
            "test*",
            IndexResolution.valid(EsIndexGenerator.esIndex("test*", Map.of("hex", keywordOrText)))
        ).stripErrorPrefix(true);

        analyzer.error("from test* | eval x = to_long(hex, typo)", containsString("Unknown column [typo]"));
        analyzer.error("from test* | eval x = to_integer(hex, typo)", containsString("Unknown column [typo]"));
    }

    public void testUnsupportedAndMultiTypedFields() {
        final String unsupported = "unsupported";
        final String multiTyped = "multi_typed";

        EsField unsupportedField = new UnsupportedEsField(unsupported, List.of("flattened"));
        // Use linked maps/sets to fix the order in the error message.
        LinkedHashSet<String> ipIndices = new LinkedHashSet<>();
        ipIndices.add("test1");
        ipIndices.add("test2");
        ipIndices.add("test3");
        ipIndices.add("test4");
        ipIndices.add("test5");
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put("ip", ipIndices);
        typesToIndices.put("keyword", Set.of("test6"));
        EsField multiTypedField = new InvalidMappedField(multiTyped, typesToIndices);

        // Also add an unsupported/multityped field under the names `int` and `double` so we can use `LOOKUP int_number_names ...` and
        // `LOOKUP double_number_names` without renaming the fields first.
        IndexResolution indexWithUnsupportedAndMultiTypedField = IndexResolution.valid(
            EsIndexGenerator.esIndex(
                "test*",
                Map.of(unsupported, unsupportedField, multiTyped, multiTypedField, "int", unsupportedField, "double", multiTypedField)
            )
        );
        TestAnalyzer analyzer = analyzer().addIndex("test*", indexWithUnsupportedAndMultiTypedField)
            .addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "client_cidr", "client_cidr", "client_cidr", "mapping-client_cidr.json")
            .stripErrorPrefix(true);

        analyzer.error(
            "from test* | dissect unsupported \"%{foo}\"",
            equalTo("1:22: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | dissect multi_typed \"%{foo}\"",
            equalTo(
                "1:22: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        analyzer.error(
            "from test* | grok unsupported \"%{WORD:foo}\"",
            equalTo("1:19: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | grok multi_typed \"%{WORD:foo}\"",
            equalTo(
                "1:19: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        analyzer.error(
            "from test* | enrich client_cidr on unsupported",
            equalTo("1:36: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | enrich client_cidr on multi_typed",
            equalTo(
                "1:36: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        analyzer.error(
            "from test* | eval x = unsupported",
            equalTo("1:23: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | eval x = multi_typed",
            equalTo(
                "1:23: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        analyzer.error(
            "from test* | eval x = to_lower(unsupported)",
            equalTo("1:32: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | eval x = to_lower(multi_typed)",
            equalTo(
                "1:32: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        analyzer.error(
            "from test* | stats count(1) by unsupported",
            equalTo("1:32: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | stats count(1) by multi_typed",
            equalTo(
                "1:32: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );
        if (EsqlCapabilities.Cap.INLINE_STATS.isEnabled()) {
            analyzer.error(
                "from test* | inline stats count(1) by unsupported",
                equalTo("1:39: Cannot use field [unsupported] with unsupported type [flattened]")
            );
            analyzer.error(
                "from test* | inline stats count(1) by multi_typed",
                equalTo(
                    "1:39: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                        + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
                )
            );
        }

        analyzer.error(
            "from test* | stats values(unsupported)",
            equalTo("1:27: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | stats values(multi_typed)",
            equalTo(
                "1:27: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );
        if (EsqlCapabilities.Cap.INLINE_STATS.isEnabled()) {
            analyzer.error(
                "from test* | inline stats values(unsupported)",
                equalTo("1:34: Cannot use field [unsupported] with unsupported type [flattened]")
            );
            analyzer.error(
                "from test* | inline stats values(multi_typed)",
                equalTo(
                    "1:34: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                        + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
                )
            );
        }

        analyzer.error(
            "from test* | stats values(unsupported)",
            equalTo("1:27: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | stats values(multi_typed)",
            equalTo(
                "1:27: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        if (EsqlCapabilities.Cap.LOOKUP_V4.isEnabled()) {
            // LOOKUP with unsupported type
            analyzer.error(
                "from test* | lookup_🐔 int_number_names on int",
                equalTo("1:43: column type mismatch, table column was [integer] and original column was [unsupported]")
            );
            // LOOKUP with multi-typed field
            analyzer.error(
                "from test* | lookup_🐔 double_number_names on double",
                equalTo("1:46: column type mismatch, table column was [double] and original column was [unsupported]")
            );
        }

        analyzer.error(
            "from test* | mv_expand unsupported",
            equalTo("1:24: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | mv_expand multi_typed",
            equalTo(
                "1:24: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        analyzer.error(
            "from test* | rename unsupported as x",
            equalTo("1:21: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | rename multi_typed as x",
            equalTo(
                "1:21: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        if (EsqlCapabilities.Cap.FILLNULL.isEnabled()) {
            analyzer.error(
                "from test* | fillnull DEFAULT ON unsupported",
                equalTo("1:34: Cannot use field [unsupported] with unsupported type [flattened]")
            );
            analyzer.error(
                "from test* | fillnull DEFAULT ON multi_typed",
                equalTo(
                    "1:34: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                        + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
                )
            );
            analyzer.error(
                "from test* | fillnull 0 ON unsupported",
                equalTo("1:28: Cannot use field [unsupported] with unsupported type [flattened]")
            );
            analyzer.error(
                "from test* | fillnull 0 ON multi_typed",
                equalTo(
                    "1:28: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                        + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
                )
            );
        }

        // Verify that UnsupportedAttribute can pass through KEEP (Project) unchanged without error.
        // This is valid because the field is just being projected, not used in operations.
        analyzer.query("from test* | keep unsupported");
        analyzer.query("from test* | keep multi_typed");

        // Verify that renaming UnsupportedAttribute fails even after passing through KEEP.
        // This validates the fix for EsqlProject consolidation: the rename check runs unconditionally,
        // not gated by Project.expressionsResolved() which treats UnsupportedAttribute as resolved.
        analyzer.error(
            "from test* | keep unsupported | rename unsupported as x",
            equalTo("1:40: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | keep multi_typed | rename multi_typed as x",
            equalTo(
                "1:40: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        analyzer.error(
            "from test* | sort unsupported asc",
            equalTo("1:19: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | sort multi_typed desc",
            equalTo(
                "1:19: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        analyzer.error(
            "from test* | where unsupported is null",
            equalTo("1:20: Cannot use field [unsupported] with unsupported type [flattened]")
        );
        analyzer.error(
            "from test* | where multi_typed is not null",
            equalTo(
                "1:20: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );

        for (String functionName : List.of("to_timeduration", "to_dateperiod")) {
            String lineNumber = functionName.equalsIgnoreCase("to_timeduration") ? "47" : "45";
            String errorType = functionName.equalsIgnoreCase("to_timeduration") ? "time_duration" : "date_period";
            analyzer.error(
                "from test* | eval x = now() + " + functionName + "(unsupported)",
                equalTo("1:" + lineNumber + ": Cannot use field [unsupported] with unsupported type [flattened]")
            );
            analyzer.error(
                "from test* | eval x = now() + " + functionName + "(multi_typed)",
                equalTo("1:" + lineNumber + ": argument of [" + functionName + "(multi_typed)] must be a constant, received [multi_typed]")
            );
            analyzer.error(
                "from test* | eval x = unsupported, y = now() + " + functionName + "(x)",
                containsString("1:23: Cannot use field [unsupported] with unsupported type [flattened]")
            );
            analyzer.error(
                "from test* | eval x = multi_typed, y = now() + " + functionName + "(x)",
                containsString(
                    "1:48: argument of ["
                        + functionName
                        + "(x)] must be ["
                        + errorType
                        + " or string], "
                        + "found value [x] type [unsupported]"
                )
            );
        }

        analyzer.error(
            "from test* METADATA _id, _index, _score | FORK (where true) (where true) | FUSE",
            equalTo("1:76: cannot use [double] as an input of FUSE. Consider using [DROP double] before FUSE.")
        );

        // Testing the combo of FORK w/ an unsupported and multi-typed field
        analyzer.error(
            "from test* | FORK (where true) | eval x = multi_typed",
            equalTo(
                "1:43: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [ip] in [test1, test2, test3] and [2] other indices, [keyword] in [test6]"
            )
        );
    }

    public void testForkUnsupportedFields() {
        // After FORK, unsupported-type fields should still produce "Cannot use field [...] with unsupported type [...]",
        // not the degraded "found value [...] type [unsupported]" message (#147603).
        TestAnalyzer agesAnalyzer = analyzer().addIndex("ages", "mapping-ages.json").stripErrorPrefix(true);
        agesAnalyzer.error(
            "from ages | FORK (where true) | eval x = concat(age_range, \"abc\")",
            containsString("Cannot use field [age_range] with unsupported type [integer_range]")
        );
        agesAnalyzer.error(
            "from ages | FORK (where true) | eval x = mv_slice(age_range, 2, 3)",
            containsString("Cannot use field [age_range] with unsupported type [integer_range]")
        );
        agesAnalyzer.error(
            "from ages | FORK (where true) | eval x = age_range",
            containsString("Cannot use field [age_range] with unsupported type [integer_range]")
        );
        agesAnalyzer.error(
            "from ages | FORK (where true) | sort age_range asc",
            containsString("Cannot use field [age_range] with unsupported type [integer_range]")
        );
        agesAnalyzer.error(
            "from ages | FORK (where true) | where age_range is null",
            containsString("Cannot use field [age_range] with unsupported type [integer_range]")
        );
    }

    public void testForkWithSourceInOneBranch() {
        // A FORK/UnionAll branch that lacks a _source column present in a sibling branch gets that column null-filled by
        // Analyzer.resolveMergePlan with a Literal(null, DataType.SOURCE). That null SOURCE literal lands in a synthesized Eval.
        // SOURCE is excluded from DataType.isRepresentableInExpression, so Eval.postAnalysisVerification must carve out a null SOURCE
        // literal or it wrongly fails the query with "EVAL does not support type [_source]".
        defaultAnalyzer().query("FROM test METADATA _source | FORK (WHERE emp_no > 0) (WHERE emp_no > 0 | DROP _source)");
    }

    public void testRoundFunctionInvalidInputs() {
        defaultAnalyzer().error(
            "row a = 1, b = \"c\" | eval x = round(b, 3)",
            equalTo("1:31: first argument of [round(b, 3)] must be [numeric], found value [b] type [keyword]")
        );
        defaultAnalyzer().error(
            "row a = 1, b = \"c\" | eval x = round(b)",
            equalTo("1:31: first argument of [round(b)] must be [numeric], found value [b] type [keyword]")
        );
        defaultAnalyzer().error(
            "row a = 1, b = \"c\" | eval x = round(a, b)",
            equalTo(
                "1:31: second argument of [round(a, b)] must be [whole number except unsigned_long or counter types], "
                    + "found value [b] type [keyword]"
            )
        );
        defaultAnalyzer().error(
            "row a = 1, b = \"c\" | eval x = round(a, 3.5)",
            equalTo(
                "1:31: second argument of [round(a, 3.5)] must be [whole number except unsigned_long or counter types], "
                    + "found value [3.5] type [double]"
            )
        );
    }

    public void testImplicitCastingErrorMessages() {
        defaultAnalyzer().error(
            "row a = round(123.45, \"c\")",
            equalTo("1:23: Cannot convert string [c] to [LONG], error [Cannot parse number [c]]")
        );
        defaultAnalyzer().error(
            "row a = 1 | eval x = acos(\"c\")",
            equalTo("1:27: Cannot convert string [c] to [DOUBLE], error [Cannot parse number [c]]")
        );
        defaultAnalyzer().error(
            "row a = 1 | eval x = round(acos(\"c\"),\"a\")",
            equalTo(
                "1:33: Cannot convert string [c] to [DOUBLE], error [Cannot parse number [c]]\n"
                    + "line 1:38: Cannot convert string [a] to [LONG], error [Cannot parse number [a]]"
            )
        );
        defaultAnalyzer().error(
            "row ip4 = to_ip(\"1.2.3.4\") | eval ip4_prefix = ip_prefix(ip4, \"x\", 0)",
            equalTo("1:63: Cannot convert string [x] to [INTEGER], error [Cannot parse number [x]]")
        );
        defaultAnalyzer().error(
            "ROW a=[3, 5, 1, 6] | EVAL avg_a = MV_AVG(\"a\")",
            equalTo("1:42: Cannot convert string [a] to [DOUBLE], error [Cannot parse number [a]]")
        );
        defaultAnalyzer().error(
            "from test | where `languages.*` in (1, 2)",
            equalTo("1:19: Unknown column [languages.*], did you mean any of [languages, languages.byte, languages.long, languages.short]?")
        );
        defaultAnalyzer().error("from test | eval x = func(languages) | where x in (1, 2)", equalTo("1:22: Unknown function [func]"));
        defaultAnalyzer().error(
            "from test | eval x = coalesce( `languages.*`, languages, 0 )",
            equalTo("1:32: Unknown column [languages.*], did you mean any of [languages, languages.byte, languages.long, languages.short]?")
        );
        defaultAnalyzer().error(
            "from test | eval x = func(languages) | eval y = coalesce(x, languages, 0 )",
            containsString("function [func]")
        );
    }

    public void testAggsExpressionsInStatsAggs() {
        defaultAnalyzer().error(
            "from test | eval z = 2 | stats x = avg(z), salary by emp_no",
            equalTo("1:44: column [salary] must appear in the STATS BY clause or be used in an aggregate function")
        );
        defaultAnalyzer().error(
            "from test | stats max(max(salary)) by first_name",
            equalTo("1:23: nested aggregations [max(salary)] not allowed inside other aggregations [max(max(salary))]")
        );
        defaultAnalyzer().error(
            "from test | stats w_avg = weighted_avg(salary, count(*)) by first_name",
            equalTo("1:48: nested aggregations [count(*)] not allowed inside other aggregations " + "[weighted_avg(salary, count(*))]")
        );
        defaultAnalyzer().error(
            "from test | stats count(avg(first_name)) by first_name",
            equalTo(
                "1:25: argument of [avg(first_name)] must be [aggregate_metric_double,"
                    + " exponential_histogram, tdigest or numeric except unsigned_long or counter types],"
                    + " found value [first_name] type [keyword]"
            )
        );
        defaultAnalyzer().error(
            "from test | stats x = percentile(languages, languages) by emp_no",
            equalTo("1:23: second argument of [percentile(languages, languages)] must be a constant, received [languages]")
        );
        defaultAnalyzer().error(
            "from test | stats x = count_distinct(languages, languages) by emp_no",
            equalTo("1:23: second argument of [count_distinct(languages, languages)] must be a constant, received [languages]")
        );
        // no agg function
        defaultAnalyzer().error("from test | stats 5 by emp_no", equalTo("1:19: expected an aggregate function but found [5]"));

        // don't allow naked group
        defaultAnalyzer().error(
            "from test | stats emp_no BY emp_no",
            equalTo("1:19: grouping key [emp_no] already specified in the STATS BY clause")
        );
        // don't allow naked group - even when it's an expression
        defaultAnalyzer().error(
            "from test | stats languages + emp_no BY languages + emp_no",
            equalTo("1:19: grouping key [languages + emp_no] already specified in the STATS BY clause")
        );
        // don't allow group alias
        defaultAnalyzer().error(
            "from test | stats e BY e = languages + emp_no",
            equalTo("1:19: grouping key [e] already specified in the STATS BY clause")
        );
        if (EsqlCapabilities.Cap.NAME_QUALIFIERS.isEnabled()) {
            defaultAnalyzer().error(
                "from test | stats [q].[e] BY [q].[e]",
                equalTo("1:19: grouping key [[q].[e]] already specified in the STATS BY clause")
            );
            defaultAnalyzer().error(
                "from test | stats [q].[e] BY x = [q].[e]",
                equalTo("1:19: Cannot specify grouping expression [[q].[e]] as an aggregate")
            );
        }

        defaultAnalyzer().error(
            "from test | stats languages + emp_no BY e = languages + emp_no",
            allOf(
                containsString(
                    "column [emp_no] cannot be used as an aggregate once declared in the STATS BY grouping key [e = languages + emp_no]"
                ),
                containsString(
                    " column [languages] cannot be used as an aggregate once declared in the STATS BY grouping key [e = languages + emp_no]"
                )
            )
        );
    }

    public void testAggsInsideGrouping() {
        defaultAnalyzer().error(
            "from test| stats max(languages) by max(languages)",
            equalTo("1:36: cannot use an aggregate [max(languages)] for grouping")
        );
    }

    public void testAggFilterOnNonAggregates() {
        defaultAnalyzer().error(
            "from test | stats emp_no + 1 where languages > 1 by emp_no",
            equalTo("1:36: WHERE clause allowed only for aggregate functions, none found in [emp_no + 1 where languages > 1]")
        );
        defaultAnalyzer().error(
            "from test | stats abs(emp_no + languages) % 2 WHERE languages > 1 by emp_no, languages",
            equalTo(
                "1:53: WHERE clause allowed only for aggregate functions, none found in [abs(emp_no + languages) % 2 WHERE languages > 1]"
            )
        );
    }

    public void testAggFilterOnBucketingOrAggFunctions() {
        // query passes when the bucket function is part of the BY clause
        defaultAnalyzer().query("from test | stats max(languages) WHERE bucket(salary, 10) > 1 by bucket(salary, 10)");

        // but fails if it's different
        defaultAnalyzer().error(
            "row a = 1 | stats sum(a) where bucket(a, 3) > -1 by bucket(a,2)",
            equalTo("1:32: can only use grouping function [bucket(a, 3)] as part of the BY clause")
        );

        defaultAnalyzer().error(
            "from test | stats max(languages) WHERE bucket(salary, 10) > 1 by emp_no",
            equalTo("1:40: can only use grouping function [bucket(salary, 10)] as part of the BY clause")
        );

        defaultAnalyzer().error(
            "from test | stats max(languages) WHERE max(salary) > 1 by emp_no",
            equalTo("1:40: cannot use aggregate function [max(salary)] in aggregate WHERE clause [max(languages) WHERE max(salary) > 1]")
        );

        defaultAnalyzer().error(
            "from test | stats max(languages) WHERE max(salary) + 2 > 1 by emp_no",
            equalTo(
                "1:40: cannot use aggregate function [max(salary)] in aggregate WHERE clause [max(languages) WHERE max(salary) + 2 > 1]"
            )
        );

        defaultAnalyzer().error(
            "from test | stats m = max(languages), min(languages) WHERE m + 2 > 1 by emp_no",
            equalTo("1:60: Unknown column [m]")
        );
    }

    public void testDescribeVerifiesItsInput() {
        defaultAnalyzer().error(
            "from test | where 1 | describe",
            equalTo("1:19: Condition expression needs to be boolean, found [INTEGER]")
        );
        defaultAnalyzer().error(
            "from test | stats c = count(*) by emp_no | where c + 1 | describe | keep name",
            equalTo("1:50: Condition expression needs to be boolean, found [LONG]")
        );
    }

    public void testAggWithNonBooleanFilter() {
        for (String filter : List.of("\"true\"", "1", "1 + 0", "concat(\"a\", \"b\")")) {
            String type = (filter.equals("1") || filter.equals("1 + 0")) ? "INTEGER" : "KEYWORD";
            defaultAnalyzer().error(
                "from test | where " + filter,
                equalTo("1:19: Condition expression needs to be boolean, found [" + type + "]")
            );
            for (String by : List.of("", " by languages", " by bucket(salary, 10)")) {
                defaultAnalyzer().error(
                    "from test | stats count(*) where " + filter + by,
                    equalTo("1:34: Condition expression needs to be boolean, found [" + type + "]")
                );
            }
        }
    }

    public void testGroupingInsideAggsAsAgg() {
        defaultAnalyzer().error(
            "from test| stats bucket(emp_no, 5.) by emp_no",
            equalTo("1:18: can only use grouping function [bucket(emp_no, 5.)] as part of the BY clause")
        );
        defaultAnalyzer().error(
            "from test| stats bucket(emp_no, 5.)",
            equalTo("1:18: can only use grouping function [bucket(emp_no, 5.)] as part of the BY clause")
        );
        defaultAnalyzer().error(
            "from test| stats bucket(emp_no, 5.) by bucket(emp_no, 6.)",
            equalTo("1:18: can only use grouping function [bucket(emp_no, 5.)] as part of the BY clause")
        );
        defaultAnalyzer().error(
            "from test| stats 3 + bucket(emp_no, 5.) by bucket(emp_no, 6.)",
            equalTo("1:22: can only use grouping function [bucket(emp_no, 5.)] as part of the BY clause")
        );
    }

    public void testGroupingInsideAggsAsGrouping() {
        defaultAnalyzer().error(
            "from test| stats bucket(emp_no, 5.) by bucket(emp_no, 5.)",
            equalTo("1:18: grouping function [bucket(emp_no, 5.)] cannot be used as an aggregate once declared in the STATS BY clause")
        );
        defaultAnalyzer().error(
            "from test| stats bucket(emp_no, 5.) by emp_no, bucket(emp_no, 5.)",
            equalTo("1:18: grouping function [bucket(emp_no, 5.)] cannot be used as an aggregate once declared in the STATS BY clause")
        );
        defaultAnalyzer().error(
            "from test| stats bucket(emp_no, 5.) by x = bucket(emp_no, 5.)",
            equalTo("1:18: grouping function [bucket(emp_no, 5.)] cannot be used as an aggregate once declared in the STATS BY clause")
        );
        defaultAnalyzer().error(
            "from test| stats z = bucket(emp_no, 5.) by x = bucket(emp_no, 5.)",
            equalTo("1:22: grouping function [bucket(emp_no, 5.)] cannot be used as an aggregate once declared in the STATS BY clause")
        );
        defaultAnalyzer().error(
            "from test| stats y = bucket(emp_no, 5.) by y = bucket(emp_no, 5.)",
            equalTo("1:22: grouping function [bucket(emp_no, 5.)] cannot be used as an aggregate once declared in the STATS BY clause")
        );
        defaultAnalyzer().error(
            "from test| stats z = bucket(emp_no, 5.) by bucket(emp_no, 5.)",
            equalTo("1:22: grouping function [bucket(emp_no, 5.)] cannot be used as an aggregate once declared in the STATS BY clause")
        );
    }

    public void testGroupingInsideGrouping() {
        defaultAnalyzer().error(
            "from test| stats max(emp_no) by bucket(bucket(emp_no, 5.), 6.)",
            equalTo("1:40: cannot nest grouping functions; found [bucket(emp_no, 5.)] inside [bucket(bucket(emp_no, 5.), 6.)]")
        );
    }

    public void testInvalidBucketCalls() {
        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(emp_no, 5, \"2000-01-01\")",
            containsString(
                "function expects exactly four arguments when the first one is of type [INTEGER] and the second of type [INTEGER]"
            )
        );

        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(emp_no, 1 week, \"2000-01-01\")",
            containsString(
                "second argument of [bucket(emp_no, 1 week, \"2000-01-01\")] must be [numeric], found value [1 week] type [date_period]"
            )
        );

        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(hire_date, 5.5, \"2000-01-01\")",
            containsString(
                "second argument of [bucket(hire_date, 5.5, \"2000-01-01\")] must be [integral, date_period or time_duration], "
                    + "found value [5.5] type [double]"
            )
        );

        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(hire_date, 5, 1 day, 1 month)",
            containsString(
                "third argument of [bucket(hire_date, 5, 1 day, 1 month)] must be [datetime, date_nanos or string], "
                    + "found value [1 day] type [date_period]"
            )
        );

        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(hire_date, 5, \"2000-01-01\", 1 month)",
            containsString(
                "fourth argument of [bucket(hire_date, 5, \"2000-01-01\", 1 month)] must be [datetime, date_nanos or string], "
                    + "found value [1 month] type [date_period]"
            )
        );

        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(hire_date, 5, \"2000-01-01\")",
            containsString(
                "function expects exactly four arguments when the first one is of type [DATETIME] and the second of type [INTEGER]"
            )
        );

        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(emp_no, \"5\")",
            containsString("second argument of [bucket(emp_no, \"5\")] must be [numeric], found value [\"5\"] type [keyword]")
        );

        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(hire_date, \"5\")",
            containsString(
                "second argument of [bucket(hire_date, \"5\")] must be [integral, date_period or time_duration], "
                    + "found value [\"5\"] type [keyword]"
            )
        );
    }

    public void testAggsWithInvalidGrouping() {
        defaultAnalyzer().error(
            "from test| stats max(languages) + languages by l = languages % 3",
            equalTo(
                "1:35: column [languages] cannot be used as an aggregate once declared in the STATS BY grouping key [l = languages % 3]"
            )
        );
    }

    public void testGroupingAlias() throws Exception {
        defaultAnalyzer().error(
            "from test | stats l = languages + 3 by l = languages % 3 | keep l",
            equalTo(
                "1:23: column [languages] cannot be used as an aggregate once declared in the STATS BY grouping key [l = languages % 3]"
            )
        );
    }

    public void testGroupingAliasDuplicate() throws Exception {
        defaultAnalyzer().error(
            "from test| stats l = languages + 3 by l = languages % 3, l = languages, l = languages % 2 | keep l",
            equalTo(
                "1:22: column [languages] cannot be used as an aggregate once declared in the STATS BY grouping key [l = languages % 3]"
            )
        );

        defaultAnalyzer().error(
            "from test| stats l = languages + 3, l = languages % 2  by l = languages % 3 | keep l",
            equalTo(
                "1:22: column [languages] cannot be used as an aggregate once declared in the STATS BY grouping key [l = languages % 3]"
            )
        );

    }

    // A grouping that a later one of the same name shadows is still verified, before the aggregate drops it (#165753).
    public void testShadowedGroupingIsStillVerified() {
        String typeError = "first argument of [gender + 1] must be [date_nanos, datetime, numeric or dense_vector], "
            + "found value [gender] type [keyword]";
        defaultAnalyzer().error("from test | stats y = count(x) by x = gender + 1, x = emp_no", containsString(typeError));
        defaultAnalyzer().error("from test | stats y = count(x) by x = emp_no, x = gender + 1", containsString(typeError));
    }

    public void testAggsIgnoreCanonicalGrouping() {
        // the grouping column should appear verbatim - ignore canonical representation as they complicate things significantly
        // for no real benefit (1+languages != languages + 1)
        defaultAnalyzer().error(
            "from test| stats max(languages) + 1 + languages by l = languages + 1",
            equalTo(
                "1:39: column [languages] cannot be used as an aggregate once declared in the STATS BY grouping key [l = languages + 1]"
            )
        );
    }

    public void testAggsWithoutAgg() {
        // should work
        defaultAnalyzer().error(
            "from test| stats max(languages) + salary by l = languages + 1",
            equalTo("1:35: column [salary] must appear in the STATS BY clause or be used in an aggregate function")
        );
    }

    public void testAggsInsideEval() throws Exception {
        defaultAnalyzer().error(
            "row a = 1, b = 2 | eval x = max(b)",
            equalTo("1:29: aggregate function [max(b)] not allowed outside STATS command")
        );
    }

    public void testGroupingInAggs() {
        defaultAnalyzer().error("""
             from test
            |stats e = salary + max(salary) by languages
            """, equalTo("2:12: column [salary] must appear in the STATS BY clause or be used in an aggregate function"));
    }

    public void testBucketOnlyInAggs() {
        defaultAnalyzer().error(
            "FROM test | WHERE ABS(BUCKET(emp_no, 100.)) > 0",
            equalTo("1:23: cannot use grouping function [BUCKET(emp_no, 100.)] outside of a STATS or LIMIT BY command")
        );
        defaultAnalyzer().error(
            "FROM test | EVAL 3 + BUCKET(emp_no, 100.)",
            equalTo("1:22: cannot use grouping function [BUCKET(emp_no, 100.)] outside of a STATS or LIMIT BY command")
        );
        defaultAnalyzer().error(
            "FROM test | SORT BUCKET(emp_no, 100.)",
            equalTo("1:18: cannot use grouping function [BUCKET(emp_no, 100.)] outside of a STATS or LIMIT BY command")
        );
    }

    public void testBucketAllowedInLimitBy() {
        // Bare evaluatable grouping function as the LIMIT BY key.
        defaultAnalyzer().query("FROM test | LIMIT 1 BY BUCKET(emp_no, 100.)");
        // Wrapped in a scalar expression.
        defaultAnalyzer().query("FROM test | LIMIT 1 BY BUCKET(emp_no, 100.) + 1");
        // Combined with a regular field grouping.
        defaultAnalyzer().query("FROM test | LIMIT 1 BY BUCKET(emp_no, 100.), languages");
    }

    public void testCategorizeNotAllowedInLimitBy() {
        // Stateful grouping functions still require a STATS context.
        defaultAnalyzer().error(
            "FROM test | LIMIT 1 BY CATEGORIZE(first_name)",
            equalTo("1:24: cannot use grouping function [CATEGORIZE(first_name)] outside of a STATS command")
        );
    }

    public void testUnsupportedGroupKeyTypesNotAllowedInLimitBy() {
        analyzer().addK8sDownsampled()
            .stripErrorPrefix(true)
            .error(
                "FROM k8s | LIMIT 1 BY network.eth0.tx",
                equalTo(
                    "1:23: cannot group by on [aggregate_metric_double] type for grouping [network.eth0.tx]; "
                        + "use a groupable type or drop it"
                )
            );
        analyzer().addIndex("exp_histo_sample", "exp_histo_sample-mappings.json")
            .stripErrorPrefix(true)
            .error(
                "FROM exp_histo_sample | LIMIT 1 BY responseTime",
                equalTo(
                    "1:36: cannot group by on [exponential_histogram] type for grouping [responseTime]; "
                        + "use a groupable type or drop it"
                )
            );
        analyzer().addIndex("decades", "mapping-decades.json")
            .stripErrorPrefix(true)
            .error(
                "FROM decades | LIMIT 1 BY date_range",
                equalTo("1:27: cannot group by on [date_range] type for grouping [date_range]; use a groupable type or drop it")
            );
        tsdb().error(
            "FROM test | LIMIT 1 BY network.bytes_in",
            equalTo("1:24: cannot group by on [counter_long] type for grouping [network.bytes_in]; " + "use a groupable type or drop it")
        );
    }

    public void testUnsupportedGroupKeyTypesNotAllowedInStatsBy() {
        analyzer().addK8sDownsampled()
            .stripErrorPrefix(true)
            .error(
                "FROM k8s | STATS count(*) BY network.eth0.tx",
                equalTo(
                    "1:30: cannot group by on [aggregate_metric_double] type for grouping [network.eth0.tx]; "
                        + "use a groupable type or drop it"
                )
            );
        analyzer().addIndex("exp_histo_sample", "exp_histo_sample-mappings.json")
            .stripErrorPrefix(true)
            .error(
                "FROM exp_histo_sample | STATS count(*) BY responseTime",
                equalTo(
                    "1:43: cannot group by on [exponential_histogram] type for grouping [responseTime]; "
                        + "use a groupable type or drop it"
                )
            );
        analyzer().addIndex("decades", "mapping-decades.json")
            .stripErrorPrefix(true)
            .error(
                "FROM decades | STATS count(*) BY date_range",
                equalTo("1:34: cannot group by on [date_range] type for grouping [date_range]; use a groupable type or drop it")
            );
        analyzer().addIndex("test", "mapping-all-types.json")
            .stripErrorPrefix(true)
            .error(
                "FROM test | STATS count(*) BY dense_vector",
                equalTo("1:31: cannot group by on [dense_vector] type for grouping [dense_vector]")
            );
    }

    public void testFlattenedAllowedInLimitBy() {
        assumeTrue("requires GROUP_BY_FLATTENED capability", EsqlCapabilities.Cap.GROUP_BY_FLATTENED.isEnabled());
        analyzer().addIndex("flattened_otel_logs", "mapping-flattened_otel_logs.json")
            .query("FROM flattened_otel_logs | LIMIT 1 BY resource.attributes");
        analyzer().addIndex("flattened_otel_logs", "mapping-flattened_otel_logs.json")
            .query("FROM flattened_otel_logs | LIMIT 1 BY attributes");
    }

    public void testFlattenedAllowedInStatsBy() {
        assumeTrue("requires GROUP_BY_FLATTENED capability", EsqlCapabilities.Cap.GROUP_BY_FLATTENED.isEnabled());
        analyzer().addIndex("flattened_otel_logs", "mapping-flattened_otel_logs.json")
            .query("FROM flattened_otel_logs | STATS count(*) BY attributes");
        analyzer().addIndex("flattened_otel_logs", "mapping-flattened_otel_logs.json")
            .query("FROM flattened_otel_logs | STATS count(*) BY resource.attributes");
    }

    public void testDoubleRenamingField() {
        defaultAnalyzer().error(
            "from test | rename emp_no as r1, r1 as r2, emp_no as r3 | keep r3",
            equalTo("1:44: Column [emp_no] renamed to [r1] and is no longer available [emp_no as r3]")
        );
    }

    public void testDuplicateRenaming() {
        defaultAnalyzer().error(
            "from test | rename emp_no as r1, emp_no as r1 | keep r1",
            equalTo("1:34: Column [emp_no] renamed to [r1] and is no longer available [emp_no as r1]")
        );
    }

    public void testDoubleRenamingReference() {
        defaultAnalyzer().error(
            "from test | rename emp_no as r1, r1 as r2, first_name as x, r1 as r3 | keep r3",
            equalTo("1:61: Column [r1] renamed to [r2] and is no longer available [r1 as r3]")
        );
    }

    public void testDropAfterRenaming() {
        defaultAnalyzer().error("from test | rename emp_no as r1 | drop emp_no", equalTo("1:40: Unknown column [emp_no]"));
    }

    public void testDropUnknownPattern() {
        defaultAnalyzer().error("from test | drop foobar*", equalTo("1:18: No matches found for pattern [foobar*]"));
    }

    public void testNonStringFieldsInDissect() {
        defaultAnalyzer().error(
            "from test | dissect emp_no \"%{foo}\"",
            equalTo("1:21: Dissect only supports KEYWORD or TEXT values, found expression [emp_no] type [INTEGER]")
        );
    }

    public void testNonStringFieldsInGrok() {
        defaultAnalyzer().error(
            "from test | grok emp_no \"%{WORD:foo}\"",
            equalTo("1:18: Grok only supports KEYWORD or TEXT values, found expression [emp_no] type [INTEGER]")
        );
    }

    public void testMixedNonConvertibleTypesInIn() {
        defaultAnalyzer().error(
            "from test | where emp_no in (1, \"two\")",
            equalTo("1:19: 2nd argument of [emp_no in (1, \"two\")] must be [integer], found value [\"two\"] type [keyword]")
        );
    }

    public void testMixedNumericalNonConvertibleTypesInIn() {
        defaultAnalyzer().error(
            "from test | where 3 in (1, to_ul(3))",
            equalTo("1:19: 2nd argument of [3 in (1, to_ul(3))] must be [integer], found value [to_ul(3)] type [unsigned_long]")
        );
        defaultAnalyzer().error(
            "from test | where to_ul(3) in (1, 3)",
            equalTo("1:19: 1st argument of [to_ul(3) in (1, 3)] must be [unsigned_long], found value [1] type [integer]")
        );
    }

    public void testUnsignedLongTypeMixInComparisons() {
        List<String> types = DataType.types()
            .stream()
            .filter(dt -> dt.isNumeric() && DataType.isRepresentableInExpression(dt) && dt != UNSIGNED_LONG)
            .map(DataType::typeName)
            .toList();
        for (var type : types) {
            for (var comp : List.of("==", "!=", ">", ">=", "<=", "<")) {
                String left, right, leftType, rightType;
                if (randomBoolean()) {
                    left = "ul";
                    leftType = "unsigned_long";
                    right = "n";
                    rightType = type;
                } else {
                    left = "n";
                    leftType = type;
                    right = "ul";
                    rightType = "unsigned_long";
                }
                var operation = left + " " + comp + " " + right;
                defaultAnalyzer().error(
                    "row n = to_" + type + "(1), ul = to_ul(1) | where " + operation,
                    containsString(
                        "first argument of ["
                            + operation
                            + "] is ["
                            + leftType
                            + "] and second is ["
                            + rightType
                            + "]."
                            + " [unsigned_long] can only be operated on together with another [unsigned_long]"
                    )
                );
            }
        }
    }

    public void testUnsignedLongTypeMixInArithmetics() {
        List<String> types = DataType.types()
            .stream()
            .filter(dt -> dt.isNumeric() && DataType.isRepresentableInExpression(dt) && dt != UNSIGNED_LONG)
            .map(DataType::typeName)
            .toList();
        for (var type : types) {
            for (var operation : List.of("+", "-", "*", "/", "%")) {
                String left, right, leftType, rightType;
                if (randomBoolean()) {
                    left = "ul";
                    leftType = "unsigned_long";
                    right = "n";
                    rightType = type;
                } else {
                    left = "n";
                    leftType = type;
                    right = "ul";
                    rightType = "unsigned_long";
                }
                var op = left + " " + operation + " " + right;
                defaultAnalyzer().error(
                    "row n = to_" + type + "(1), ul = to_ul(1) | eval " + op,
                    containsString("[" + operation + "] has arguments with incompatible types [" + leftType + "] and [" + rightType + "]")
                );
            }
        }
    }

    public void testUnsignedLongNegation() {
        defaultAnalyzer().error(
            "row x = to_ul(1) | eval y = -x",
            equalTo("1:29: argument of [-x] must be [numeric, date_period or time_duration], found value [x] type [unsigned_long]")
        );
    }

    /**
     * Test that null comparisons are valid and don't produce type incompatibility errors.
     * Null should be compatible with any type in binary comparisons.
     */
    public void testNullComparisonValidation() {
        // null compared with numeric types (all comparison operators)
        defaultAnalyzer().query("from test | where emp_no == ?", new Object[] { null });
        defaultAnalyzer().query("from test | where null == emp_no");
        defaultAnalyzer().query("from test | where emp_no != null");
        defaultAnalyzer().query("from test | where emp_no > null");
        defaultAnalyzer().query("from test | where emp_no < null");
        defaultAnalyzer().query("from test | where emp_no >= null");
        defaultAnalyzer().query("from test | where emp_no <= null");

        // null compared with string types
        defaultAnalyzer().query("from test | where first_name == null");
        defaultAnalyzer().query("from test | where null != first_name");

        // null compared with datetime
        defaultAnalyzer().query("from test | where hire_date == null");
        defaultAnalyzer().query("from test | where null > hire_date");

        // ROW with null comparisons
        defaultAnalyzer().query("ROW x = null, y = \"foo\" | WHERE x == y");
        defaultAnalyzer().query("ROW x = null, y = 1 | WHERE x > y");
        defaultAnalyzer().query("ROW x = null, y = 1 | WHERE x < y");
        defaultAnalyzer().query("ROW x = null, y = 1 | WHERE x >= y");
        defaultAnalyzer().query("ROW x = null, y = 1 | WHERE x <= y");
        defaultAnalyzer().query("ROW x = null, y = 1 | WHERE x != y");

        // Two nulls comparison
        defaultAnalyzer().query("ROW x = null, y = null | WHERE x == y");

        // null on both left and right sides with EVAL
        defaultAnalyzer().query("ROW x = null, y = 1 | EVAL result = x == y");
        defaultAnalyzer().query("ROW x = 1, y = null | EVAL result = x == y");

        // null with different types should all pass validation
        defaultAnalyzer().query("from test | where null == salary");
        defaultAnalyzer().query("from test | where null == languages");

        // null compared with unsigned_long (all comparison operators)
        // unsigned_long normally can't mix with other numeric types, but null should be compatible
        defaultAnalyzer().query("row ul = to_ul(1) | where ul == null");
        defaultAnalyzer().query("row ul = to_ul(1) | where ul != null");
        defaultAnalyzer().query("row ul = to_ul(1) | where ul > null");
        defaultAnalyzer().query("row ul = to_ul(1) | where ul >= null");
        defaultAnalyzer().query("row ul = to_ul(1) | where ul < null");
        defaultAnalyzer().query("row ul = to_ul(1) | where ul <= null");
        defaultAnalyzer().query("row ul = to_ul(1) | where null == ul");
        defaultAnalyzer().query("row ul = to_ul(1) | where null != ul");
        defaultAnalyzer().query("row ul = to_ul(1) | where null > ul");
        defaultAnalyzer().query("row ul = to_ul(1) | where null < ul");

        // unsigned_long with null in EVAL
        defaultAnalyzer().query("row ul = to_ul(1) | eval result = ul == null");
        defaultAnalyzer().query("row ul = to_ul(1) | eval result = null == ul");
    }

    /**
     * Test that null in IN expressions is valid and doesn't produce type incompatibility errors.
     * Null should be compatible with any type in IN lists.
     */
    public void testNullInExpressionValidation() {
        // null in IN list with integer field
        defaultAnalyzer().query("from test | where emp_no in (1, null)");
        defaultAnalyzer().query("from test | where emp_no in (null)");
        defaultAnalyzer().query("from test | where emp_no in (1, 2, null)");

        // null value tested against IN list
        defaultAnalyzer().query("ROW x = null | WHERE x in (1, 2, 3)");
        defaultAnalyzer().query("ROW x = null | WHERE x in (\"foo\", \"bar\")");

        // null in IN list with keyword field
        defaultAnalyzer().query("from test | where first_name in (\"Georgi\", null)");
        defaultAnalyzer().query("from test | where first_name in (null)");

        // null in IN list with datetime field
        defaultAnalyzer().query("from test | where hire_date in (null)");

        // null in IN list with unsigned_long
        defaultAnalyzer().query("row ul = to_ul(1) | where ul in (to_ul(1), null)");
        defaultAnalyzer().query("row ul = to_ul(1) | where ul in (null)");

        // null value IN unsigned_long list
        defaultAnalyzer().query("ROW x = null | WHERE x in (to_ul(1), to_ul(2))");

        // EVAL with IN containing null
        defaultAnalyzer().query("ROW x = 1 | EVAL result = x in (1, null)");
        defaultAnalyzer().query("ROW x = 1 | EVAL result = x in (null)");
        defaultAnalyzer().query("ROW x = null | EVAL result = x in (1, 2)");
        defaultAnalyzer().query("ROW x = null | EVAL result = x in (null)");
    }

    public void testSumOnDate() {
        defaultAnalyzer().error(
            "from test | stats sum(hire_date)",
            equalTo(
                "1:19: argument of [sum(hire_date)] must be [aggregate_metric_double,"
                    + " exponential_histogram, tdigest or numeric except unsigned_long or counter types],"
                    + " found value [hire_date] type [datetime]"
            )
        );
    }

    public void testWrongInputParam() {
        defaultAnalyzer().error(
            "from test | where emp_no == ?",
            equalTo("1:19: first argument of [emp_no == ?] is [numeric] so second argument must also be [numeric] but was [keyword]"),
            "foo"
        );
    }

    public void testPeriodAndDurationInRowAssignment() {
        for (var unit : TIME_DURATIONS) {
            defaultAnalyzer().error("row a = 1 " + unit, equalTo("1:9: cannot use [1 " + unit + "] directly in a row assignment"));
            defaultAnalyzer().error(
                "row a = 1 " + unit + "::time_duration",
                equalTo("1:9: cannot use [1 " + unit + "::time_duration] directly in a row assignment")
            );
            defaultAnalyzer().error(
                "row a = \"1 " + unit + "\"::time_duration",
                equalTo("1:9: cannot use [\"1 " + unit + "\"::time_duration] directly in a row assignment")
            );
            defaultAnalyzer().error(
                "row a = to_timeduration(1 " + unit + ")",
                equalTo("1:9: cannot use [to_timeduration(1 " + unit + ")] directly in a row assignment")
            );
            defaultAnalyzer().error(
                "row a = to_timeduration(\"1 " + unit + "\")",
                equalTo("1:9: cannot use [to_timeduration(\"1 " + unit + "\")] directly in a row assignment")
            );
        }
        for (var unit : DATE_PERIODS) {
            defaultAnalyzer().error("row a = 1 " + unit, equalTo("1:9: cannot use [1 " + unit + "] directly in a row assignment"));
            defaultAnalyzer().error(
                "row a = 1 " + unit + "::date_period",
                equalTo("1:9: cannot use [1 " + unit + "::date_period] directly in a row assignment")
            );
            defaultAnalyzer().error(
                "row a = \"1 " + unit + "\"::date_period",
                equalTo("1:9: cannot use [\"1 " + unit + "\"::date_period] directly in a row assignment")
            );
            defaultAnalyzer().error(
                "row a = to_dateperiod(1 " + unit + ")",
                equalTo("1:9: cannot use [to_dateperiod(1 " + unit + ")] directly in a row assignment")
            );
            defaultAnalyzer().error(
                "row a = to_dateperiod(\"1 " + unit + "\")",
                equalTo("1:9: cannot use [to_dateperiod(\"1 " + unit + "\")] directly in a row assignment")
            );
        }
        defaultAnalyzer().error(
            "ROW a = NULL::time_duration",
            equalTo("1:9: cannot use [NULL::time_duration] directly in a row assignment")
        );
        defaultAnalyzer().error("ROW a = NULL::date_period", equalTo("1:9: cannot use [NULL::date_period] directly in a row assignment"));
    }

    public void testSubtractDateTimeFromTemporal() {
        for (var unit : TIME_DURATIONS) {
            defaultAnalyzer().error(
                "row 1 " + unit + " - now() ",
                equalTo(
                    "1:5: [-] arguments are in unsupported order: cannot subtract a [DATETIME] value [now()] "
                        + "from a [TIME_DURATION] amount [1 "
                        + unit
                        + "]"
                )
            );
            defaultAnalyzer().error(
                "row 1 " + unit + "::time_duration" + " - now() ",
                equalTo(
                    "1:5: [-] arguments are in unsupported order: cannot subtract a [DATETIME] value [now()] "
                        + "from a [TIME_DURATION] amount [1 "
                        + unit
                        + "::time_duration]"
                )
            );
            defaultAnalyzer().error(
                "row \"1 " + unit + "\"::time_duration" + " - now() ",
                equalTo(
                    "1:5: [-] arguments are in unsupported order: cannot subtract a [DATETIME] value [now()] "
                        + "from a [TIME_DURATION] amount [\"1 "
                        + unit
                        + "\"::time_duration]"
                )
            );
            defaultAnalyzer().error(
                "row to_timeduration(1 " + unit + ") - now() ",
                equalTo(
                    "1:5: [-] arguments are in unsupported order: cannot subtract a [DATETIME] value [now()] "
                        + "from a [TIME_DURATION] amount [to_timeduration(1 "
                        + unit
                        + ")]"
                )
            );
            defaultAnalyzer().error(
                "row to_timeduration(\"1 " + unit + "\") - now() ",
                equalTo(
                    "1:5: [-] arguments are in unsupported order: cannot subtract a [DATETIME] value [now()] "
                        + "from a [TIME_DURATION] amount [to_timeduration(\"1 "
                        + unit
                        + "\")]"
                )
            );
        }
        for (var unit : DATE_PERIODS) {
            defaultAnalyzer().error(
                "row 1 " + unit + " - now() ",
                equalTo(
                    "1:5: [-] arguments are in unsupported order: cannot subtract a [DATETIME] value [now()] "
                        + "from a [DATE_PERIOD] amount [1 "
                        + unit
                        + "]"
                )
            );
            defaultAnalyzer().error(
                "row 1 " + unit + "::date_period" + " - now() ",
                equalTo(
                    "1:5: [-] arguments are in unsupported order: cannot subtract a [DATETIME] value [now()] "
                        + "from a [DATE_PERIOD] amount [1 "
                        + unit
                        + "::date_period]"
                )
            );
            defaultAnalyzer().error(
                "row \"1 " + unit + "\"::date_period" + " - now() ",
                equalTo(
                    "1:5: [-] arguments are in unsupported order: cannot subtract a [DATETIME] value [now()] "
                        + "from a [DATE_PERIOD] amount [\"1 "
                        + unit
                        + "\"::date_period]"
                )
            );
            defaultAnalyzer().error(
                "row to_dateperiod(1 " + unit + ") - now() ",
                equalTo(
                    "1:5: [-] arguments are in unsupported order: cannot subtract a [DATETIME] value [now()] "
                        + "from a [DATE_PERIOD] amount [to_dateperiod(1 "
                        + unit
                        + ")]"
                )
            );
            defaultAnalyzer().error(
                "row to_dateperiod(\"1 " + unit + "\") - now() ",
                equalTo(
                    "1:5: [-] arguments are in unsupported order: cannot subtract a [DATETIME] value [now()] "
                        + "from a [DATE_PERIOD] amount [to_dateperiod(\"1 "
                        + unit
                        + "\")]"
                )
            );
        }
    }

    public void testPeriodAndDurationInEval() {
        for (var unit : TIME_DURATIONS) {
            defaultAnalyzer().error(
                "row x = 1 | eval y = 1 " + unit,
                equalTo("1:18: EVAL does not support type [time_duration] as the return data type of expression [1 " + unit + "]")
            );
            defaultAnalyzer().error(
                "row x = 1 | eval y = 1 " + unit + "::time_duration",
                equalTo(
                    "1:18: EVAL does not support type [time_duration] as the return data type of expression [1 " + unit + "::time_duration]"
                )
            );
            defaultAnalyzer().error(
                "row x = 1 | eval y = \"1 " + unit + "\"::time_duration",
                equalTo(
                    "1:18: EVAL does not support type [time_duration] as the return data type of expression [\"1 "
                        + unit
                        + "\"::time_duration]"
                )
            );
            defaultAnalyzer().error(
                "row x = 1 | eval y = to_timeduration(1 " + unit + ")",
                equalTo(
                    "1:18: EVAL does not support type [time_duration] as the return data type of expression [to_timeduration(1 "
                        + unit
                        + ")]"
                )
            );
            defaultAnalyzer().error(
                "row x = 1 | eval y = to_timeduration(\"1 " + unit + "\")",
                equalTo(
                    "1:18: EVAL does not support type [time_duration] as the return data type of expression [to_timeduration(\"1 "
                        + unit
                        + "\")]"
                )
            );
        }
        for (var unit : DATE_PERIODS) {
            defaultAnalyzer().error(
                "row x = 1 | eval y = 1 " + unit,
                equalTo("1:18: EVAL does not support type [date_period] as the return data type of expression [1 " + unit + "]")
            );
            defaultAnalyzer().error(
                "row x = 1 | eval y = 1 " + unit + "::date_period",
                equalTo(
                    "1:18: EVAL does not support type [date_period] as the return data type of expression [1 " + unit + "::date_period]"
                )
            );
            defaultAnalyzer().error(
                "row x = 1 | eval y = \"1 " + unit + "\"::date_period",
                equalTo(
                    "1:18: EVAL does not support type [date_period] as the return data type of expression [\"1 " + unit + "\"::date_period]"
                )
            );
            defaultAnalyzer().error(
                "row x = 1 | eval y = to_dateperiod(1 " + unit + ")",
                equalTo(
                    "1:18: EVAL does not support type [date_period] as the return data type of expression [to_dateperiod(1 " + unit + ")]"
                )
            );
            defaultAnalyzer().error(
                "row x = 1 | eval y = to_dateperiod(\"1 " + unit + "\")",
                equalTo(
                    "1:18: EVAL does not support type [date_period] as the return data type of expression [to_dateperiod(\"1 "
                        + unit
                        + "\")]"
                )
            );
        }
        defaultAnalyzer().error(
            "ROW x = 1 | EVAL y = NULL::time_duration",
            equalTo("1:18: EVAL does not support type [time_duration] as the return data type of expression [NULL::time_duration]")
        );
        defaultAnalyzer().error(
            "ROW x = 1 | EVAL y = NULL::date_period",
            equalTo("1:18: EVAL does not support type [date_period] as the return data type of expression [NULL::date_period]")
        );
    }

    public void testPeriodAndDurationInStats() {
        for (var unit : TIME_DURATIONS) {
            defaultAnalyzer().error(
                "ROW x = 1 | STATS COUNT(*) BY 1 " + unit,
                equalTo("1:31: cannot group by on [time_duration] type for grouping [1 " + unit + "]; use a groupable type or drop it")
            );
        }
        for (var unit : DATE_PERIODS) {
            defaultAnalyzer().error(
                "ROW x = 1 | STATS COUNT(*) BY 1 " + unit,
                equalTo("1:31: cannot group by on [date_period] type for grouping [1 " + unit + "]; use a groupable type or drop it")
            );
        }
    }

    public void testPeriodAndDurationInSort() {
        for (var unit : TIME_DURATIONS) {
            defaultAnalyzer().error("ROW x = 1 | SORT 1 " + unit, equalTo("1:18: cannot sort on time_duration"));
        }
        for (var unit : DATE_PERIODS) {
            defaultAnalyzer().error("ROW x = 1 | SORT 1 " + unit, equalTo("1:18: cannot sort on date_period"));
        }
    }

    public void testPeriodAndDurationInLimitBy() {
        for (var unit : TIME_DURATIONS) {
            defaultAnalyzer().error(
                "ROW x = 1 | LIMIT 1 BY 1 " + unit,
                equalTo("1:24: cannot group by on [time_duration] type for grouping [1 " + unit + "]; use a groupable type or drop it")
            );
        }
        for (var unit : DATE_PERIODS) {
            defaultAnalyzer().error(
                "ROW x = 1 | LIMIT 1 BY 1 " + unit,
                equalTo("1:24: cannot group by on [date_period] type for grouping [1 " + unit + "]; use a groupable type or drop it")
            );
        }
    }

    public void testPeriodAndDurationInInlineStats() {
        assumeTrue("INLINE STATS must be enabled", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        for (var unit : TIME_DURATIONS) {
            defaultAnalyzer().error(
                "ROW x = 1 | INLINE STATS COUNT(*) BY 1 " + unit,
                equalTo("1:38: cannot group by on [time_duration] type for grouping [1 " + unit + "]; use a groupable type or drop it")
            );
        }
        for (var unit : DATE_PERIODS) {
            defaultAnalyzer().error(
                "ROW x = 1 | INLINE STATS COUNT(*) BY 1 " + unit,
                equalTo("1:38: cannot group by on [date_period] type for grouping [1 " + unit + "]; use a groupable type or drop it")
            );
        }
    }

    public void testPeriodAndDurationInChangePoint() {
        assumeTrue("change_point must be enabled", EsqlCapabilities.Cap.CHANGE_POINT.isEnabled());
        assumeTrue("change_point_by must be enabled", EsqlCapabilities.Cap.CHANGE_POINT_BY.isEnabled());
        // Keys are qualifiedNames so we can't use literals; test via columns. The ROW assignment also
        // fires an error but the CHANGE_POINT key error still appears in the output.
        defaultAnalyzer().error(
            """
                ROW key = NULL::time_duration, value = 0
                | CHANGE_POINT value ON key""",
            containsString("CHANGE_POINT only supports sortable keys, found expression [key] type [TIME_DURATION]")
        );
        defaultAnalyzer().error(
            """
                ROW key = NULL::date_period, value = 0
                | CHANGE_POINT value ON key""",
            containsString("CHANGE_POINT only supports sortable keys, found expression [key] type [DATE_PERIOD]")
        );
        // BY groupings accept expressions, so literals work directly.
        for (var unit : TIME_DURATIONS) {
            defaultAnalyzer().error(
                "ROW key = 0, value = 0 | CHANGE_POINT value ON key BY 1 " + unit,
                equalTo("1:55: CHANGE_POINT grouping only supports sortable values, found expression [1 " + unit + "] type [TIME_DURATION]")
            );
        }
        for (var unit : DATE_PERIODS) {
            defaultAnalyzer().error(
                "ROW key = 0, value = 0 | CHANGE_POINT value ON key BY 1 " + unit,
                equalTo("1:55: CHANGE_POINT grouping only supports sortable values, found expression [1 " + unit + "] type [DATE_PERIOD]")
            );
        }
    }

    public void testFilterNonBoolField() {
        defaultAnalyzer().error("from test | where emp_no", equalTo("1:19: Condition expression needs to be boolean, found [INTEGER]"));

        defaultAnalyzer().error(
            "from test | where concat(first_name, \"foobar\")",
            equalTo("1:19: Condition expression needs to be boolean, found [KEYWORD]")
        );
    }

    public void testFilterNullField() {
        // `where null` should return empty result set
        defaultAnalyzer().query("from test | where null");

        // Value null of type `BOOLEAN`
        defaultAnalyzer().query("from test | where null::boolean");

        // Provide `NULL` type in `EVAL`
        defaultAnalyzer().query("from test | EVAL x = null | where x");

        // `to_string(null)` is of `KEYWORD` type null, resulting in `to_string(null) == "abc"` being of `BOOLEAN`
        defaultAnalyzer().query("from test | where to_string(null) == \"abc\"");

        // Other DataTypes can contain null values
        defaultAnalyzer().error(
            "from test | where null::string",
            equalTo("1:19: Condition expression needs to be boolean, found [KEYWORD]")
        );
        defaultAnalyzer().error(
            "from test | where null::integer",
            equalTo("1:19: Condition expression needs to be boolean, found [INTEGER]")
        );
        defaultAnalyzer().error(
            "from test | EVAL x = null::datetime | where x",
            equalTo("1:45: Condition expression needs to be boolean, found [DATETIME]")
        );
    }

    public void testFilterDateConstant() {
        defaultAnalyzer().error("from test | where 1 year", equalTo("1:19: Condition expression needs to be boolean, found [DATE_PERIOD]"));
        defaultAnalyzer().error(
            "from test | where \"1 year\"::date_period",
            equalTo("1:19: Condition expression needs to be boolean, found [DATE_PERIOD]")
        );
        defaultAnalyzer().error(
            "from test | where to_dateperiod(\"1 year\")",
            equalTo("1:19: Condition expression needs to be boolean, found [DATE_PERIOD]")
        );
    }

    public void testNestedAggField() {
        defaultAnalyzer().error("from test | stats c = avg(avg)", equalTo("1:27: Unknown column [avg]"));
    }

    public void testNotFoundFieldInNestedFunction() {
        defaultAnalyzer().error("from test | stats c = avg by missing + 1, not_found", equalTo("""
            1:30: Unknown column [missing]
            line 1:43: Unknown column [not_found]
            line 1:23: Unknown column [avg]"""));
    }

    public void testMultipleAggsOutsideStats() {
        defaultAnalyzer().error(
            "from test | eval s = sum(salary), l = avg(languages) | where salary > avg(salary) and emp_no > median(emp_no)",
            equalTo("""
                1:71: aggregate function [avg(salary)] not allowed outside STATS command
                line 1:96: aggregate function [median(emp_no)] not allowed outside STATS command
                line 1:22: aggregate function [sum(salary)] not allowed outside STATS command
                line 1:39: aggregate function [avg(languages)] not allowed outside STATS command""")
        );
    }

    public void testSpatialSort() {
        String prefix = "ROW wkt = [\"POINT(42.9711 -14.7553)\", \"POINT(75.8093 22.7277)\"] | MV_EXPAND wkt ";
        defaultAnalyzer().error(
            prefix + "| EVAL shape = TO_GEOPOINT(wkt) | limit 5 | sort shape",
            equalTo("1:130: cannot sort on geo_point")
        );
        defaultAnalyzer().error(
            prefix + "| EVAL shape = TO_CARTESIANPOINT(wkt) | limit 5 | sort shape",
            equalTo("1:136: cannot sort on cartesian_point")
        );
        defaultAnalyzer().error(
            prefix + "| EVAL shape = TO_GEOSHAPE(wkt) | limit 5 | sort shape",
            equalTo("1:130: cannot sort on geo_shape")
        );
        defaultAnalyzer().error(
            prefix + "| EVAL shape = TO_CARTESIANSHAPE(wkt) | limit 5 | sort shape",
            equalTo("1:136: cannot sort on cartesian_shape")
        );
        var airports = analyzer().addAirports().stripErrorPrefix(true);
        var airportsWeb = analyzer().addIndex("airports_web", "mapping-airports_web.json").stripErrorPrefix(true);
        var countriesBbox = analyzer().addIndex("countries_bbox", "mapping-countries_bbox.json").stripErrorPrefix(true);
        var countriesBboxWeb = analyzer().addIndex("countries_bbox_web", "mapping-countries_bbox_web.json").stripErrorPrefix(true);
        airports.error("FROM airports | LIMIT 5 | sort location", equalTo("1:32: cannot sort on geo_point"));
        airportsWeb.error("FROM airports_web | LIMIT 5 | sort location", equalTo("1:36: cannot sort on cartesian_point"));
        countriesBbox.error("FROM countries_bbox | LIMIT 5 | sort shape", equalTo("1:38: cannot sort on geo_shape"));
        countriesBboxWeb.error("FROM countries_bbox_web | LIMIT 5 | sort shape", equalTo("1:42: cannot sort on cartesian_shape"));
        for (String grid : new String[] { "geohash", "geotile", "geohex" }) {
            String gridFunc = "ST_" + grid.toUpperCase(Locale.ROOT);
            String literalQuery = prefix + "| EVAL grid = " + gridFunc + "(TO_GEOPOINT(wkt),1) | limit 5 | sort grid";
            String indexQuery = "FROM airports | LIMIT 5 | EVAL grid = " + gridFunc + "(location, 1) | sort grid";
            String literalError = "1:" + (136 + grid.length()) + ": cannot sort on " + grid;
            String indexError = "1:" + (63 + grid.length()) + ": cannot sort on " + grid;
            if (EsqlCapabilities.Cap.SPATIAL_GRID_TYPES.isEnabled() == false) {
                literalError = "1:95: Unknown function [" + gridFunc + "]";
                indexError = "1:39: Unknown function [" + gridFunc + "]";
            }
            defaultAnalyzer().error(literalQuery, startsWith(literalError));
            airports.error(indexQuery, startsWith(indexError));
        }
    }

    public void testSourceSorting() {
        defaultAnalyzer().error("from test metadata _source | sort _source", equalTo("1:35: cannot sort on _source"));
    }

    public void testFlattenedSorting() {
        assumeTrue("Requires FLATTENED_DATATYPE capability", EsqlCapabilities.Cap.FLATTENED_DATATYPE.isEnabled());
        var index = analyzer().addIndex("flattened_otel_logs", "mapping-flattened_otel_logs.json").stripErrorPrefix(true);
        index.error("FROM flattened_otel_logs | SORT attributes | LIMIT 3", equalTo("1:33: cannot sort on flattened"));
        index.error("FROM flattened_otel_logs | SORT resource.attributes | LIMIT 3", equalTo("1:33: cannot sort on flattened"));
    }

    public void testDateRangeSorting() {
        analyzer().addIndex("decades", "mapping-decades.json")
            .stripErrorPrefix(true)
            .error("FROM decades | SORT date_range", equalTo("1:21: cannot sort on date_range"));
    }

    public void testDoubleRangeOperations() {
        assumeTrue("requires GROUP_BY_DOUBLE_RANGE capability", EsqlCapabilities.Cap.GROUP_BY_DOUBLE_RANGE.isEnabled());
        analyzer().addIndex("heights", "mapping-heights.json")
            .stripErrorPrefix(true)
            .error("FROM heights | SORT height_range", containsString("cannot sort on double_range"));
        analyzer().addIndex("heights", "mapping-heights.json").query("FROM heights | STATS count(*) BY height_range");
        analyzer().addIndex("heights", "mapping-heights.json").query("FROM heights | LIMIT 1 BY height_range");
        analyzer().addIndex("heights", "mapping-heights.json")
            .addLookupIndex("heights_lookup", "mapping-heights.json")
            .stripErrorPrefix(true)
            .error(
                "FROM heights | LOOKUP JOIN heights_lookup ON height_range",
                containsString("JOIN with right field [height_range] of type [DOUBLE_RANGE] is not supported")
            );
    }

    public void testFieldExtractFirstArgumentMustBeFlattened() {
        assumeTrue("Requires FIELD_EXTRACT_FUNCTION capability", EsqlCapabilities.Cap.FIELD_EXTRACT_FUNCTION.isEnabled());
        var index = analyzer().addIndex("flattened_otel_logs", "mapping-flattened_otel_logs.json").stripErrorPrefix(true);
        index.error(
            "FROM flattened_otel_logs | EVAL x = field_extract(@timestamp, \"a\")",
            equalTo(
                "1:37: first argument of [field_extract(@timestamp, \"a\")] must be [flattened], "
                    + "found value [@timestamp] type [datetime]"
            )
        );
    }

    public void testCountersSorting() {
        Map<DataType, String> counterDataTypes = Map.of(
            COUNTER_DOUBLE,
            "network.message_in",
            COUNTER_INTEGER,
            "network.message_out",
            COUNTER_LONG,
            "network.bytes_out"
        );
        for (DataType counterDT : counterDataTypes.keySet()) {
            var fieldName = counterDataTypes.get(counterDT);
            tsdb().error("from test | sort " + fieldName, equalTo("1:18: cannot sort on " + counterDT.name().toLowerCase(Locale.ROOT)));
        }
    }

    public void testInlineImpossibleConvert() {
        defaultAnalyzer().error(
            "ROW false::ip",
            equalTo("1:5: argument of [false::ip] must be [ip or string], found value [false] type [boolean]")
        );
    }

    public void testAggregateOnCounter() {
        tsdb().error(
            "FROM test | STATS min(network.bytes_in)",
            equalTo(
                "1:19: argument of [min(network.bytes_in)] must be"
                    + " [boolean, date, ip, string, version, aggregate_metric_double,"
                    + " exponential_histogram, tdigest or numeric except counter types],"
                    + " found value [network.bytes_in] type [counter_long]"
            )
        );

        tsdb().error(
            "FROM test | STATS max(network.bytes_in)",
            equalTo(
                "1:19: argument of [max(network.bytes_in)] must be"
                    + " [boolean, date, ip, string, version, aggregate_metric_double, exponential_histogram,"
                    + " tdigest or numeric except counter types],"
                    + " found value [network.bytes_in] type [counter_long]"
            )
        );
    }

    /**
     * Counting and presence functions only look at whether a value exists, so they accept counters like any other field.
     */
    public void testCountPresentAbsentOnCounter() {
        tsdb().query("FROM test | STATS count(network.bytes_out), present(network.bytes_out), absent(network.bytes_out)");
        tsdb().query(
            "TS test | STATS sum(count_over_time(network.bytes_out)), max(present_over_time(network.bytes_out)),"
                + " max(absent_over_time(network.bytes_out))"
        );
    }

    public void testGroupByCounter() {
        tsdb().error(
            "FROM test | STATS count(*) BY network.bytes_in",
            equalTo("1:31: cannot group by on [counter_long] type for grouping [network.bytes_in]; " + "use a groupable type or drop it")
        );
        tsdb().error(
            "FROM test | STATS present(name) BY network.bytes_in",
            equalTo("1:36: cannot group by on [counter_long] type for grouping [network.bytes_in]; " + "use a groupable type or drop it")
        );
    }

    public void testRenameOrDropTimestmapWithRate() {
        k8s().error(
            "TS k8s | RENAME @timestamp AS newTs | STATS max(rate(network.total_cost))  BY tbucket = bucket(newTs, 1hour)",
            equalTo("1:49: [rate(network.total_cost)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );

        k8s().error(
            "TS k8s | DROP @timestamp | STATS max(rate(network.total_cost))",
            equalTo("1:38: [rate(network.total_cost)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );
    }

    public void testRenameOrDropTimestmapWithLastOverTime() {
        k8s().error(
            "TS k8s | RENAME @timestamp AS newTs | STATS max(last_over_time(network.eth0.tx))  BY tbucket = bucket(newTs, 1hour)",
            equalTo("1:49: [last_over_time(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );

        k8s().error(
            "TS k8s | DROP @timestamp | STATS max(last_over_time(network.eth0.tx))",
            equalTo("1:38: [last_over_time(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );
    }

    public void testRenameOrDropTimestmapWithFirstOverTime() {
        k8s().error(
            "TS k8s | RENAME @timestamp AS newTs | STATS max(first_over_time(network.eth0.tx))  BY tbucket = bucket(newTs, 1hour)",
            equalTo("1:49: [first_over_time(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );

        k8s().error(
            "TS k8s | DROP @timestamp | STATS max(first_over_time(network.eth0.tx))",
            equalTo("1:38: [first_over_time(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );
    }

    public void testRenameOrDropTimestmapWithIncrease() {
        k8s().error(
            "TS k8s | RENAME @timestamp AS newTs | STATS max(increase(network.eth0.tx))  BY tbucket = bucket(newTs, 1hour)",
            equalTo("1:49: [increase(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );

        k8s().error(
            "TS k8s | DROP @timestamp | STATS max(increase(network.eth0.tx))",
            equalTo("1:38: [increase(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );
    }

    public void testRenameOrDropTimestmapWithIRate() {
        k8s().error(
            "TS k8s | RENAME @timestamp AS newTs | STATS max(irate(network.eth0.tx))  BY tbucket = bucket(newTs, 1hour)",
            equalTo("1:49: [irate(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );

        k8s().error(
            "TS k8s | DROP @timestamp | STATS max(irate(network.eth0.tx))",
            equalTo("1:38: [irate(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );
    }

    public void testRenameOrDropTimestmapWithDelta() {
        k8s().error(
            "TS k8s | RENAME @timestamp AS newTs | STATS max(delta(network.eth0.tx))  BY tbucket = bucket(newTs, 1hour)",
            equalTo("1:49: [delta(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );

        k8s().error(
            "TS k8s | DROP @timestamp | STATS max(delta(network.eth0.tx))",
            equalTo("1:38: [delta(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );
    }

    public void testRenameOrDropTimestmapWithIDelta() {
        k8s().error(
            "TS k8s | RENAME @timestamp AS newTs | STATS max(idelta(network.eth0.tx))  BY tbucket = bucket(newTs, 1hour)",
            equalTo("1:49: [idelta(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );

        k8s().error(
            "TS k8s | DROP @timestamp | STATS max(idelta(network.eth0.tx))",
            equalTo("1:38: [idelta(network.eth0.tx)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );
    }

    public void testRenameOrDropTimestampWithTBucket() {
        k8s().error(
            "TS k8s | RENAME @timestamp AS newTs | STATS max(variance_over_time(network.eth0.tx))  BY tbucket = tbucket(1hour)",
            equalTo("1:100: [tbucket(1hour)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );

        k8s().error(
            "TS k8s | DROP @timestamp | STATS max(variance_over_time(network.eth0.tx)) BY tbucket = tbucket(1hour)",
            equalTo("1:88: [tbucket(1hour)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );
    }

    public void testAggsResolutionWithUnresolvedGroupings() {
        String agg_func = randomFrom(
            new String[] { "avg", "count", "count_distinct", "min", "max", "median", "median_absolute_deviation", "sum", "values" }
        );

        defaultAnalyzer().error("FROM test | STATS " + agg_func + "(emp_no) by foobar", matchesRegex("1:\\d+: Unknown column \\[foobar]"));
        defaultAnalyzer().error(
            "FROM test | STATS " + agg_func + "(x) by foobar, x = emp_no",
            matchesRegex("1:\\d+: Unknown column \\[foobar]")
        );
        defaultAnalyzer().error("FROM test | STATS " + agg_func + "(foobar) by foobar", matchesRegex("1:\\d+: Unknown column \\[foobar]"));
        defaultAnalyzer().error(
            "FROM test | STATS " + agg_func + "(foobar) by BUCKET(hire_date, 10)",
            matchesRegex(
                "1:\\d+: function expects exactly four arguments when the first one is of type \\[DATETIME]"
                    + " and the second of type \\[INTEGER]\n"
                    + "line 1:\\d+: Unknown column \\[foobar]"
            )
        );
        defaultAnalyzer().error("FROM test | STATS " + agg_func + "(foobar) by emp_no", matchesRegex("1:\\d+: Unknown column \\[foobar]"));
        // TODO: Ideally, we'd detect that count_distinct(x) doesn't require an error message.
        defaultAnalyzer().error(
            "FROM test | STATS " + agg_func + "(x) by x = foobar",
            matchesRegex("1:\\d+: Unknown column \\[foobar]\n" + "line 1:\\d+: Unknown column \\[x]")
        );
    }

    public void testNotAllowRateOutsideMetrics() {
        tsdb().error(
            "FROM test  | STATS avg(rate(network.bytes_in))",
            equalTo("1:24: time_series aggregate[rate(network.bytes_in)] can only be used with the TS command")
        );
        tsdb().error(
            "FROM test  | STATS rate(network.bytes_in)",
            equalTo("1:20: time_series aggregate[rate(network.bytes_in)] can only be used with the TS command")
        );
        tsdb().error(
            "FROM test  | STATS max_over_time(network.connections)",
            equalTo("1:20: time_series aggregate[max_over_time(network.connections)] can only be used with the TS command")
        );
        tsdb().error(
            "FROM test  | EVAL r = rate(network.bytes_in)",
            equalTo("1:23: aggregate function [rate(network.bytes_in)] not allowed outside STATS command")
        );
    }

    public void testTimeseriesAggregate() {
        tsdb().error("TS test  | STATS max(avg(rate(network.bytes_in)))", equalTo("""
            1:12: cannot use aggregate function [avg(rate(network.bytes_in))] \
            inside aggregation function [max(avg(rate(network.bytes_in)))];\
            only time-series aggregation function can be used inside another aggregation function"""));

        tsdb().error("TS test  | STATS max(avg_over_time(rate(network.bytes_in)))", equalTo("""
            1:12: cannot use aggregate function [rate(network.bytes_in)] \
            inside over-time aggregation function [avg_over_time(rate(network.bytes_in))]"""));

        tsdb().error("TS test  | STATS avg_over_time(rate(network.bytes_in))", equalTo("""
            1:12: cannot use aggregate function [rate(network.bytes_in)] \
            inside over-time aggregation function [avg_over_time(rate(network.bytes_in))]"""));

        tsdb().error(
            "TS test  | STATS COUNT(*)",
            equalTo("1:18: count_star [COUNT(*)] can't be used with TS command; use count on a field instead")
        );

        tsdb().error(
            "TS test  | STATS SPARKLINE(COUNT(*), @timestamp, 10, \"2024-01-01\", \"2024-02-01\")",
            equalTo(
                "1:18: sparkline [SPARKLINE(COUNT(*), @timestamp, 10, \"2024-01-01\", \"2024-02-01\")] can't be used with TS command\n"
                    + "line 1:12: cannot use aggregate function [COUNT(*)] inside aggregation function "
                    + "[SPARKLINE(COUNT(*), @timestamp, 10, \"2024-01-01\", \"2024-02-01\")];"
                    + "only time-series aggregation function can be used inside another aggregation function"
            )
        );

        // should not throw
        tsdb().addK8s().query("""
            TS k8s
            | STATS `event_shape` = count_distinct(network.eth0.currently_connected_clients)
            BY event_log, fMGjtTxPiPQV = bucket(@timestamp,1hour)""");
    }

    public void testSparklineRejectsMultiValuedAggs() {
        String sparklineArgs = "hire_date, 10, \"2024-01-01\", \"2024-02-01\"";
        defaultAnalyzer().error(
            "from test | stats s = SPARKLINE(TOP(avg_worked_seconds, 3, \"asc\"), " + sparklineArgs + ")",
            containsString(
                "first argument of [SPARKLINE(TOP(avg_worked_seconds, 3, \"asc\"), "
                    + sparklineArgs
                    + ")] "
                    + "must be a single-valued aggregate function, found [TOP(avg_worked_seconds, 3, \"asc\")]"
            )
        );
        defaultAnalyzer().error(
            "from test | stats s = SPARKLINE(SAMPLE(avg_worked_seconds, 3), " + sparklineArgs + ")",
            containsString("must be a single-valued aggregate function, found [SAMPLE(avg_worked_seconds, 3)]")
        );
        defaultAnalyzer().error(
            "from test | stats s = SPARKLINE(VALUES(avg_worked_seconds), " + sparklineArgs + ")",
            containsString("must be a single-valued aggregate function, found [VALUES(avg_worked_seconds)]")
        );
    }

    public void testWeightedAvg() {
        defaultAnalyzer().error(
            "row v = [1, 2, 3] | stats w_avg = weighted_avg(v, null)",
            equalTo("1:35: SECOND argument of [weighted_avg(v, null)] cannot be null or 0, received [null]")
        );
        defaultAnalyzer().error(
            "from test | stats w_avg = weighted_avg(salary, null)",
            equalTo("1:27: SECOND argument of [weighted_avg(salary, null)] cannot be null or 0, received [null]")
        );
        defaultAnalyzer().error(
            "row v = [1, 2, 3], w = null | stats w_avg = weighted_avg(v, w)",
            equalTo("1:45: SECOND argument of [weighted_avg(v, w)] cannot be null or 0, received [null]")
        );
        defaultAnalyzer().error(
            "from test | eval w = null |  stats w_avg = weighted_avg(salary, w)",
            equalTo("1:44: SECOND argument of [weighted_avg(salary, w)] cannot be null or 0, received [null]")
        );
        defaultAnalyzer().error(
            "from test | eval w = null + null |  stats w_avg = weighted_avg(salary, w)",
            equalTo("1:51: SECOND argument of [weighted_avg(salary, w)] cannot be null or 0, received [null]")
        );
        defaultAnalyzer().error(
            "row v = [1, 2, 3] | stats w_avg = weighted_avg(v, 0)",
            equalTo("1:35: SECOND argument of [weighted_avg(v, 0)] cannot be null or 0, received [0]")
        );
        defaultAnalyzer().error(
            "from test | stats w_avg = weighted_avg(salary, 0.0)",
            equalTo("1:27: SECOND argument of [weighted_avg(salary, 0.0)] cannot be null or 0, received [0.0]")
        );
    }

    public void testMatchInsideEval() throws Exception {
        defaultAnalyzer().error(
            "row title = \"brown fox\" | eval x = title:\"fox\" ",
            equalTo("1:36: [:] operator is only supported in WHERE and STATS commands or in EVAL within score(.) function")
        );
    }

    public void testFieldBasedFullTextFunctions() throws Exception {
        // MATCH and : support runtime search; after mv_expand on the same field, the expanded attribute is no
        // longer a direct FieldAttribute so isRuntimeSearch()=true and command restrictions are bypassed.
        checkFieldBasedFunctionNotAllowedAfterCommands("MATCH", "function", "match(title, \"Meditation\")");

        checkFieldBasedFunctionNotAllowedAfterCommands(":", "operator", "title : \"Meditation\"");

        // MATCH_PHRASE supports runtime search on text and keyword expressions
        fullText().query("from test | eval text = substring(title, 1) | where match_phrase(text, \"cat\")");
        fullText().query("from test | eval text=concat(title, body) | where match_phrase(text, \"cat\")");
        fullText().query("row n = null | eval text = n + 5 | where match_phrase(text::keyword, \"cat\")");
        checkFieldBasedFunctionNotAllowedAfterCommands("MATCH_PHRASE", "function", "match_phrase(title, \"Meditation\")");

        checkFieldBasedFunctionNotAllowedAfterCommands("KNN", "function", "knn(vector, [1, 2, 3])");
    }

    public void testFullTextFunctionsRuntimeAnalyzerOption() throws Exception {
        // a registered analyzer is accepted on a runtime text expression
        fullText().query("from test | eval t = to_text(concat(title, body)) | where match(t, \"cat\", {\"analyzer\": \"whitespace\"})");
        fullText().query(
            "from test | eval t = to_text(concat(title, body)) | where match_phrase(t, \"cat\", {\"analyzer\": \"whitespace\"})"
        );
    }

    public void testFullTextFunctionsRuntimeUnknownAnalyzerOption() throws Exception {
        fullText().error(
            "from test | eval t = to_text(concat(title, body)) | where match(t, \"cat\", {\"analyzer\": \"nonexistent\"})",
            containsString("[nonexistent] is not a registered analyzer")
        );
        fullText().error(
            "from test | eval t = to_text(concat(title, body)) | where match_phrase(t, \"cat\", {\"analyzer\": \"nonexistent\"})",
            containsString("[nonexistent] is not a registered analyzer")
        );
    }

    public void testToTextAnalyzerOption() throws Exception {
        // the values analyzer of a runtime text expression is declared on TO_TEXT; a registered analyzer is accepted
        fullText().query("from test | eval t = to_text(concat(title, body), {\"analyzer\": \"whitespace\"}) | where match(t, \"cat\")");
        fullText().query("from test | where match(to_text(concat(title, body), {\"analyzer\": \"whitespace\"}), \"cat\")");
        fullText().query("row s = \"cat dog\" | eval t = to_text(s, {\"analyzer\": \"whitespace\"}) | where match(t, \"cat\")");
    }

    public void testToTextUnknownAnalyzerOption() throws Exception {
        // "registered" means prebuilt or plugin-contributed; per-index custom analyzers only exist in index
        // settings, which analyzer resolution never consults, so they take this same rejection path
        fullText().error(
            "from test | eval t = to_text(concat(title, body), {\"analyzer\": \"nonexistent\"})",
            containsString("[nonexistent] is not a registered analyzer")
        );
    }

    public void testToTextInvalidOption() throws Exception {
        fullText().error(
            "from test | eval t = to_text(concat(title, body), {\"similarity\": \"bm25\"})",
            allOf(containsString("Invalid option [similarity]"), containsString("expected one of [analyzer]"))
        );
        fullText().error(
            "from test | eval t = to_text(concat(title, body), {\"analyzer\": 42})",
            containsString("[42] is not a registered analyzer")
        );
    }

    private static final String TO_TEXT_ANALYZER_REJECTION_REASON =
        ": it would require re-analyzing values row by row rather than searching the index,"
            + " likely a major and unintended performance degradation";

    public void testToTextAnalyzerOptionOnIndexMappedField() throws Exception {
        String reason = TO_TEXT_ANALYZER_REJECTION_REASON;
        // for an index-mapped field the mapping is the source of truth for how its values are analyzed
        fullText().error(
            "from test | eval t = to_text(title, {\"analyzer\": \"whitespace\"})",
            containsString("[analyzer] option is not supported for [TO_TEXT] on index-mapped field [title]" + reason)
        );
        // also for fields the mapping declares as not analyzed: honoring the option would silently disable pushdown
        fullText().error(
            "from test | eval t = to_text(tags, {\"analyzer\": \"whitespace\"})",
            containsString("[analyzer] option is not supported for [TO_TEXT] on index-mapped field [tags]" + reason)
        );
        // the field is found through rename/alias chains too
        fullText().error(
            "from test | rename title as t2 | eval t = to_text(t2, {\"analyzer\": \"whitespace\"})",
            containsString("[analyzer] option is not supported for [TO_TEXT] on index-mapped field [t2]" + reason)
        );
        // an EVAL alias of a field is the same declaration as a RENAME: the optimizer rewrites it to a projection,
        // so it must be rejected identically
        fullText().error(
            "from test | eval x = title | eval t = to_text(x, {\"analyzer\": \"whitespace\"})",
            containsString("[analyzer] option is not supported for [TO_TEXT] on index-mapped field [x]" + reason)
        );
        fullText().error(
            "from test | rename title as r | eval x = r | eval t = to_text(x, {\"analyzer\": \"whitespace\"})",
            containsString("[analyzer] option is not supported for [TO_TEXT] on index-mapped field [x]" + reason)
        );
        // but an EVAL alias of a computed expression is a runtime column and remains a legitimate declaration site
        fullText().query("from test | eval x = concat(title, body) | eval t = to_text(x, {\"analyzer\": \"whitespace\"})");
    }

    /**
     * The documented way out of the mapping analyzer being dropped: once the column is an expression, its values
     * analyzer can be declared again on {@code TO_TEXT}, which is rejected while the field is still index-mapped.
     */
    public void testValuesAnalyzerCanBeRedeclaredAfterMvExpand() throws Exception {
        fullText().query("from test | mv_expand title | eval t = to_text(title, {\"analyzer\": \"whitespace\"}) | where match(t, \"cat\")");
    }

    /**
     * A values analyzer declared below FORK reaches the search through the fork's merged output, so every branch
     * has to agree on it. Fork's output minting keeps only one declaration per column name, which would otherwise
     * analyze the other branches' rows with an analyzer they never declared.
     */
    public void testToTextAnalyzerThroughForkOutput() throws Exception {
        // declared once, below the fork: every branch carries the same declaration
        fullText().query("""
            from test
            | eval t = to_text(concat(title, body), {"analyzer": "whitespace"})
            | fork (where true) (where true)
            | where match(t, "cat")
            """);
        // declared per branch, but in agreement
        fullText().query("""
            from test
            | fork (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
                   (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
            | where match(t, "cat")
            """);
        // conflicting declarations across branches
        fullText().error("""
            from test
            | fork (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
                   (eval t = to_text(concat(title, body), {"analyzer": "english"}))
            | where match(t, "cat")
            """, containsString("Column [t] has conflicting values analyzers in FORK branches: [english] and [whitespace]"));
        // declaring nothing is declaring the standard analyzer, so it conflicts too, whichever order the branches
        // come in - otherwise the analyzer applied would depend on which branch supplied the column first
        fullText().error("""
            from test
            | fork (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
                   (eval t = to_text(concat(title, body)))
            | where match(t, "cat")
            """, containsString("conflicting values analyzers in FORK branches"));
        fullText().error("""
            from test
            | fork (eval t = to_text(concat(title, body)))
                   (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
            | where match(t, "cat")
            """, containsString("conflicting values analyzers in FORK branches"));
        // a branch that does not produce the column at all is exempt: alignment fills it with nulls, and a column of
        // nothing but nulls has no values for a sibling's declaration to disagree with
        fullText().query("""
            from test
            | fork (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
                   (where true)
            | where match(t, "cat")
            """);
        // a null of the merged type is equally empty
        fullText().query("""
            from test
            | fork (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
                   (eval t = to_text(null))
            | where match(t, "cat")
            """);
        // an explicit null column is null-typed, and nothing widens it to the merged type, so it conflicts on data type
        fullText().error("""
            from test
            | fork (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
                   (eval t = null)
            | where match(t, "cat")
            """, containsString("Column [t] has conflicting data types in FORK branches: [NULL] and [TEXT]"));
        // ... in either order. A null-typed branch coming first represents the column in the merged output, so it is
        // the populated branch that is reported.
        fullText().error("""
            from test
            | fork (eval t = null)
                   (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
            | where match(t, "cat")
            """, containsString("Column [t] has conflicting data types in FORK branches: [TEXT] and [NULL]"));
        // a null assignment the branch then shadows is not what the branch outputs, so the exemption must not apply
        fullText().error("""
            from test
            | fork (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
                   (eval t = null | eval t = to_text(concat(title, body), {"analyzer": "english"}))
            | where match(t, "cat")
            """, containsString("conflicting values analyzers in FORK branches"));
    }

    /**
     * A FORK branch that fills a null column with {@code FILLNULL} outputs a non-null value, so the column is no longer exempt
     * from the branch agreement checks: it carries the standard analyzer and must disagree with a sibling's whitespace, in either
     * branch order. Before #166532 the fill was missed - the column kept the id of the null assignment it came from, which the
     * null-only walk had marked - so the conflict was reported in one branch order and silently accepted in the other.
     */
    public void testToTextAnalyzerThroughForkOutputWithFillNull() throws Exception {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        // the filled column holds "CAT" under the standard analyzer, which conflicts with the sibling's whitespace
        fullText().error("""
            from test
            | fork (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
                   (eval t = to_text(null) | fillnull "CAT" on t)
            | where match(t, "cat")
            """, containsString("conflicting values analyzers in FORK branches"));
        // ... and the same the other way round, so the outcome no longer depends on which branch supplied the column first
        fullText().error("""
            from test
            | fork (eval t = to_text(null) | fillnull "CAT" on t)
                   (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
            | where match(t, "cat")
            """, containsString("conflicting values analyzers in FORK branches"));
        // a FILLNULL that targets a different column leaves t null-only, so the exemption still holds and there is no conflict
        fullText().query("""
            from test
            | fork (eval t = to_text(concat(title, body), {"analyzer": "whitespace"}))
                   (eval t = to_text(null) | fillnull "CAT" on title)
            | where match(t, "cat")
            """);
    }

    public void testToTextAnalyzerOptionOnFieldAcrossSubqueries() throws Exception {
        Map<String, EsField> mapping = Map.of(
            "message",
            new TextEsField("message", Map.of(), false, false, EsField.TimeSeriesFieldType.NONE),
            "level",
            new KeywordEsField("level", Map.of(), true, Integer.MAX_VALUE, false, false, EsField.TimeSeriesFieldType.NONE)
        );
        TestAnalyzer analyzer = analyzer().addIndex(EsIndexGenerator.esIndex("logs", mapping))
            .addIndex(EsIndexGenerator.esIndex("old_logs", mapping))
            .stripErrorPrefix(true);
        // the merged column is the index-mapped field, so the error names that field rather than the FROM clause
        analyzer.error(
            """
                FROM logs, (FROM old_logs | WHERE level == "error")
                | EVAL m = TO_TEXT(message, {"analyzer": "whitespace"})
                """,
            allOf(
                containsString(
                    "[analyzer] option is not supported for [TO_TEXT] on index-mapped field [message]" + TO_TEXT_ANALYZER_REJECTION_REASON
                ),
                not(containsString("field [FROM logs"))
            )
        );
    }

    public void testToTextAnalyzerOptionOnUnionTypedField() throws Exception {
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put("keyword", Set.of("test1"));
        typesToIndices.put("text", Set.of("test2"));
        Map<String, EsField> mapping = Map.of("multi_typed", new InvalidMappedField("multi_typed", typesToIndices));
        TestAnalyzer analyzer = analyzer().addIndex("test*", IndexResolution.valid(EsIndexGenerator.esIndex("test*", mapping)))
            .stripErrorPrefix(true);
        // the conversion function is the documented way to consume a union-typed string field
        analyzer.query("from test* | eval t = to_text(multi_typed)");
        // with an analyzer the field is still index-mapped; union-type resolution must reject rather than fuse the
        // conversion into the field and silently swallow the option
        analyzer.error(
            "from test* | eval t = to_text(multi_typed, {\"analyzer\": \"whitespace\"})",
            containsString(
                "[analyzer] option is not supported for [TO_TEXT] on index-mapped field [multi_typed]" + TO_TEXT_ANALYZER_REJECTION_REASON
            )
        );
    }

    public void testFullTextFunctionsRuntimeAnalyzerOptionOnNonTextExpression() throws Exception {
        // MATCH only allows lenient on non-TEXT runtime expressions; MATCH_PHRASE still rejects all options. concat returns keyword.
        fullText().error(
            "from test | eval k = concat(title, body) | where match(k, \"cat\", {\"analyzer\": \"whitespace\"})",
            containsString("[analyzer] option is not supported for [MATCH] on non-index-mapped, non-TEXT field [k]")
        );
        fullText().error(
            "from test | eval k = concat(title, body) | where match_phrase(k, \"cat\", {\"analyzer\": \"whitespace\"})",
            containsString("Options are not supported for [MATCH_PHRASE] function call on non-index-mapped, non-TEXT field [k]")
        );
    }

    public void testFullTextFunctionsRuntimeOptionValueThatCannotBuildQuery() throws Exception {
        fullText().error(
            "from test | eval t = to_text(concat(title, body)) | where match(t, \"cat\", {\"max_expansions\": 0})",
            allOf(
                containsString("[MATCH] function failed to build query for non-index-mapped field [t]"),
                containsString("requires maxExpansions to be positive")
            )
        );
        // prefix_length does nothing without fuzziness, but a negative value still fails
        fullText().error(
            "from test | eval t = to_text(concat(title, body)) | where match(t, \"cat\", {\"prefix_length\": -1})",
            allOf(
                containsString("[MATCH] function failed to build query for non-index-mapped field [t]"),
                containsString("requires prefix length to be non-negative")
            )
        );
        // fuzzy_rewrite does nothing without fuzziness, but a typo still fails
        fullText().error(
            "from test | eval t = to_text(concat(title, body)) | where match(t, \"cat\", {\"fuzzy_rewrite\": \"constant_scor\"})",
            allOf(
                containsString("[MATCH] function failed to build query for non-index-mapped field [t]"),
                containsString("Failed to parse rewrite_method [constant_scor]")
            )
        );
        // a bad zero_terms_query throws ElasticsearchException, not IllegalArgumentException, and is reported the same way
        fullText().error(
            "from test | eval t = to_text(concat(title, body)) | where match(t, \"cat\", {\"zero_terms_query\": \"bogus\"})",
            allOf(
                containsString("[MATCH] function failed to build query for non-index-mapped field [t]"),
                containsString("unknown serialized type [bogus]")
            )
        );
        fullText().error(
            "from test | eval t = to_text(concat(title, body)) | where match_phrase(t, \"cat\", {\"slop\": -1})",
            containsString("[MATCH_PHRASE] function failed to build query for non-index-mapped field [t]")
        );
    }

    public void testMatchRuntimeQueryValueTypeMismatch() throws Exception {
        // lenient is the default, so a query value that cannot be converted to the field's type passes verification
        // (but matches nothing)
        fullText().query("from test | eval k = length(title) | where match(k, \"cat\")");
        fullText().query("from test | eval k = length(title) | where match(k, \"cat\", {\"lenient\": true})");

        // 'lenient: false' results in an error about the mismatched types
        fullText().error(
            "from test | eval k = length(title) | where match(k, \"cat\", {\"lenient\": false})",
            containsString("does not match the type ([integer]) of non-index-mapped field [k]")
        );
    }

    private void checkFieldBasedFunctionNotAllowedAfterCommands(String functionName, String functionType, String functionInvocation) {
        fullText().error(
            "from test | limit 10 | where " + functionInvocation,
            containsString("[" + functionName + "] " + functionType + " cannot be used after LIMIT")
        );
        String fieldName = "KNN".equals(functionName) ? "vector" : "title";
        fullText().error(
            "from test | STATS c = COUNT(id) BY " + fieldName + " | where " + functionInvocation,
            containsString("[" + functionName + "] " + functionType + " cannot be used after STATS")
        );
        fullText().error(
            "from test | mv_expand id | where " + functionInvocation,
            containsString("[" + functionName + "] " + functionType + " cannot be used after MV_EXPAND")
        );
        fullText().error(
            "from test | limit 1 by id | where " + functionInvocation,
            containsString("[" + functionName + "] " + functionType + " cannot be used after LIMIT")
        );
        fullText().error(
            "from test | sort id | limit 1 by id | where " + functionInvocation,
            containsString("[" + functionName + "] " + functionType + " cannot be used after LIMIT")
        );
        // After mv_expand on the searched field, the expanded attribute is no longer a direct FieldAttribute,
        // so runtime search takes over and command restrictions are bypassed.
        fullText().query("from test | mv_expand " + fieldName + " | where " + functionInvocation);
        if (EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled()) {
            fullText().error(
                "from test | dedup | where " + functionInvocation,
                containsString("[" + functionName + "] " + functionType + " cannot be used after DEDUP")
            );
        }
        supportsHighlight(fullText()).query("from test | highlight \"data\" on title | where " + functionInvocation);
    }

    public void testFullTextFunctionsAfterInlineStats() {
        assumeTrue("INLINE STATS must be enabled", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        // unlike STATS, INLINE STATS keeps every input row, so the function can still be pushed down to Lucene
        fullText().query("from test | inline stats m = max(id) by category | where match(title, \"Meditation\")");
        fullText().query("from test | inline stats m = max(id) by category | where match_phrase(title, \"Meditation\")");
        fullText().query("from test | inline stats m = max(id) by category | where title : \"Meditation\"");
        fullText().query("from test | inline stats m = max(id) | where match(title, \"Meditation\")");
        // only the INLINE STATS aggregate is exempt; a preceding STATS still collapses the rows
        fullText().error(
            "from test | stats c = count(id) by title | inline stats m = max(c) by title | where match(title, \"Meditation\")",
            containsString("[MATCH] function cannot be used after STATS")
        );
        // KQL/QSTR are unaffected: their own stricter allow-list rejects INLINE STATS regardless
        fullText().error(
            "from test | inline stats m = max(id) by category | where kql(\"title: Meditation\")",
            containsString("[KQL] function cannot be used after INLINE")
        );
        fullText().error(
            "from test | inline stats m = max(id) by category | where qstr(\"title: Meditation\")",
            containsString("[QSTR] function cannot be used after INLINE")
        );
        // SCORE is checked by checkScoreFunction, which keeps its own unconditional Aggregate restriction, so
        // wrapping an otherwise allowed MATCH in SCORE is still rejected after INLINE STATS
        fullText().error(
            "from test | inline stats m = max(id) by category | eval s = score(match(title, \"Meditation\"))",
            containsString("[SCORE] function cannot be used after INLINE")
        );
    }

    public void testRuntimeFullTextFunctionsAllowedAfterCommands() {
        checkRuntimeFullTextFunctionAllowedAfterCommands("match(t, \"Meditation\")");
        checkRuntimeFullTextFunctionAllowedAfterCommands("t : \"Meditation\"");
        checkRuntimeFullTextFunctionAllowedAfterCommands("match_phrase(t, \"Meditation\")");
    }

    /**
     * A runtime search scans the column's values row by row instead of querying the index, so it needs neither a
     * shard context nor push-down to Lucene and can sit anywhere in the pipeline. The commands checked here are the
     * ones {@code FullTextFunction#checkCommandsBeforeExpression} rejects for index-backed searches.
     */
    private void checkRuntimeFullTextFunctionAllowedAfterCommands(String functionInvocation) {
        String prefix = "from test | eval t = to_text(concat(title, body)) ";
        fullText().query(prefix + "| limit 10 | where " + functionInvocation);
        fullText().query(prefix + "| stats c = count(id) by t | where " + functionInvocation);
        fullText().query(prefix + "| limit 1 by id | where " + functionInvocation);
        fullText().query(prefix + "| sort id | limit 1 by id | where " + functionInvocation);
        // already allowed before this restriction was lifted, through the MV_EXPAND-only carve-out
        fullText().query(prefix + "| mv_expand id | where " + functionInvocation);
        if (EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled()) {
            fullText().query(prefix + "| dedup | where " + functionInvocation);
        }
    }

    /**
     * The exemption is per full-text function, not per condition: an index-backed search sharing a WHERE with a
     * runtime one still cannot be pushed to Lucene from above a pipeline breaker, so it must keep failing.
     * <p>
     * {@code Failure} equality is keyed on the node, so only one failure is reported for the condition - whichever
     * function it is walked into first. With the same function on both sides the two messages are identical, so that
     * case shows the query is rejected but not by which leg; the cases pairing different function types name the
     * index-backed one, and hold only once the runtime one stops failing.
     */
    public void testMixedRuntimeAndIndexedFullTextRejectedAfterLimit() {
        // the plainest form of the mixed condition: the same function on a runtime column and on an indexed field
        fullText().error(
            "from test | eval t = to_text(concat(title, body)) | limit 10 | where match(t, \"cat\") or match(title, \"dog\")",
            containsString("[MATCH] function cannot be used after LIMIT")
        );
        // the same with differing function types, which pins *which* of the two is rejected
        fullText().error(
            "from test | eval t = to_text(concat(title, body)) | limit 10 | where match(t, \"cat\") or match_phrase(title, \"dog\")",
            containsString("[MATCH_PHRASE] function cannot be used after LIMIT")
        );
        fullText().error(
            "from test | eval t = to_text(concat(title, body)) | limit 10 | where match_phrase(t, \"cat\") or title : \"dog\"",
            containsString("[:] operator cannot be used after LIMIT")
        );
    }

    public void testPositionalErrorOnlyNamesIndexedFieldsWhenThereIsAnAlternative() {
        fullText().error(
            "from test | limit 10 | where match(title, \"cat\")",
            containsString("[MATCH] function cannot be used after LIMIT when it targets an indexed field")
        );
        fullText().error(
            "from test | limit 10 | where qstr(\"title: cat\")",
            allOf(containsString("[QSTR] function cannot be used after LIMIT"), not(containsString("indexed field")))
        );
    }

    public void testFullTextFunctionsAfterFork() {
        // Everything FORK outputs is a ReferenceAttribute, so searching one of its columns is a runtime search and
        // carries no positional restriction. Only the functions without runtime search support still fail.
        fullText().query("from test metadata _id, _index, _score | fork (where true) (where true) | keep title | where title : \"data\"");
        fullText().query(
            "from test metadata _id, _index, _score | fork (where true) (where true) | keep title | where match(title, \"data\")"
        );
        fullText().query(
            "from test metadata _id, _index, _score | fork (where true) (where true) | keep title | where match_phrase(title, \"data\")"
        );
        // No KEEP here: unlike the general per-command check above, KQL/QSTR's own stricter allow-list also
        // rejects Project (i.e. RENAME/KEEP), and since Failure equality is keyed on the failing node - not the
        // message - that nearer failure would otherwise shadow the FORK one we're asserting on.
        fullText().error(
            "from test metadata _id, _index, _score | fork (where true) (where true) | where kql(\"field_name: Meditation\")",
            containsString("[KQL] function cannot be used after FORK")
        );
        fullText().error(
            "from test metadata _id, _index, _score | fork (where true) (where true) | where qstr(\"field_name: Meditation\")",
            containsString("[QSTR] function cannot be used after FORK")
        );
        fullText().query(
            "from test metadata _id, _index, _score | fork (where true) (where true) | keep vector | where knn(vector, [1, 2, 3])"
        );
    }

    public void testFullTextFunctionsAfterForkWithEvalInBranch() {
        // One branch supplies the mapped field and the other an EVAL column. Neither declares a values analyzer, so
        // the branches agree and the merged column is searchable.
        fullText().query(
            "from test metadata _id, _index, _score "
                + "| fork (where true) (where true | EVAL title = to_text(\"abc\")) "
                + "| keep title "
                + "| where title : \"data\""
        );
    }

    private static final String FUSED = "from test metadata _id, _index, _score "
        + "| eval t = to_text(concat(title, body)) "
        + "| fork (where title : \"a\" | limit 10) (where body : \"b\" | limit 10) "
        + "| fuse ";

    public void testRuntimeSearchRejectedAfterFuse() {
        // a mapped text field
        checkSearchRejectedAfterFuse("| where match(title, \"data\")", "[MATCH] function");
        checkSearchRejectedAfterFuse("| where title : \"data\"", "[:] operator");
        checkSearchRejectedAfterFuse("| where match_phrase(title, \"data\")", "[MATCH_PHRASE] function");
        checkSearchRejectedAfterFuse("| where knn(vector, [1, 2, 3])", "[KNN] function");
        // a keyword field
        checkSearchRejectedAfterFuse("| where match(tags, \"data\")", "[MATCH] function");
        // a column computed before FUSE
        checkSearchRejectedAfterFuse("| where match(t, \"data\")", "[MATCH] function");
        // a column computed after FUSE: the rule goes by position, not by the column searched
        checkSearchRejectedAfterFuse("| eval t2 = to_text(concat(title, \"\")) | where match(t2, \"data\")", "[MATCH] function");
        checkSearchRejectedAfterFuse("| eval v = to_dense_vector([1, 2, 3]) | where knn(v, [1, 2, 3]) | limit 5", "[KNN] function");
        // other commands between FUSE and the search
        checkSearchRejectedAfterFuse("| keep title | sort title | limit 5 | where match(title, \"data\")", "[MATCH] function");
        // combined with other conditions
        checkSearchRejectedAfterFuse("| where id > 1 and match(title, \"data\")", "[MATCH] function");
        checkSearchRejectedAfterFuse("| where tags == \"x\" or not match_phrase(title, \"data\")", "[MATCH_PHRASE] function");
        // in the filter of an aggregate function
        checkSearchRejectedAfterFuse("| stats c = count(*) where match(title, \"data\")", "[MATCH] function");
    }

    public void testRuntimeSearchRejectedAfterFuseInSubquery() {
        fullText().error(
            "from (" + FUSED + ") | where match(title, \"data\")",
            containsString("[MATCH] function cannot be used after FUSE")
        );
    }

    public void testFunctionsWithoutRuntimeSearchRejectedAfterFuse() {
        checkSearchRejectedAfterFuse("| where qstr(\"title: data\")", "[QSTR] function");
        checkSearchRejectedAfterFuse("| where kql(\"title: data\")", "[KQL] function");
        checkSearchRejectedAfterFuse("| eval s = score(match(title, \"data\"))", "[SCORE] function");
    }

    private void checkSearchRejectedAfterFuse(String commandsAfterFuse, String function) {
        fullText().error(FUSED + commandsAfterFuse, containsString(function + " cannot be used after FUSE"));
    }

    public void testSearchAllowedBeforeFuse() {
        fullText().query(FUSED);
        fullText().query(FUSED + "| where title like \"*data*\"");
        // the FUSE is in a subquery of its own, so the rows searched do not come from it
        fullText().query(
            "from test | eval t = to_text(concat(title, body)) "
                + "| where id in ("
                + FUSED
                + "| keep id) "
                + "| limit 10 "
                + "| where match(t, \"data\")"
        );
    }

    public void testHighlightAllowedAfterFuse() {
        supportsHighlight(fullText()).query(FUSED + "| highlight \"data\" on title");
        supportsHighlight(fullText()).query(FUSED + "| highlight match(title, \"data\") on title");
    }

    public void testNonFieldBasedFullTextFunctionsNotAllowedAfterCommands() throws Exception {
        checkNonFieldBasedFullTextFunctionsNotAllowedAfterCommands("QSTR", "qstr(\"field_name: Meditation\")");
        checkNonFieldBasedFullTextFunctionsNotAllowedAfterCommands("KQL", "kql(\"field_name: Meditation\")");
    }

    private void checkNonFieldBasedFullTextFunctionsNotAllowedAfterCommands(String functionName, String functionInvocation) {
        // Source commands
        defaultAnalyzer().error(
            "show info | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after SHOW")
        );
        fullText().error(
            "row a= \"Meditation\" | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after ROW")
        );

        // Processing commands
        fullText().error(
            "from test | dissect title \"%{foo}\" | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after DISSECT")
        );
        fullText().error(
            "from test | drop body | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after DROP")
        );
        fullText().addEnrichPolicy(EnrichPolicy.MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json")
            .error(
                "from test | enrich languages on category with lang = language_name | where " + functionInvocation,
                containsString("[" + functionName + "] function cannot be used after ENRICH")
            );
        fullText().error(
            "from test | eval z = 2 | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after EVAL")
        );
        fullText().error(
            "from test | grok body \"%{WORD:foo}\" | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after GROK")
        );
        fullText().error(
            "from test | keep category | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after KEEP")
        );
        fullText().error(
            "from test | limit 10 | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after LIMIT")
        );
        fullText().error(
            "from test | mv_expand body | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after MV_EXPAND")
        );
        fullText().error(
            "from test | rename body as full_body | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after RENAME")
        );
        fullText().error(
            "from test | STATS c = COUNT(*) BY category | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after STATS")
        );

        // Some combination of processing commands
        fullText().error(
            "from test | keep category | limit 10 | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after LIMIT")
        );
        fullText().error(
            "from test | limit 10 | mv_expand body | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after MV_EXPAND")
        );
        fullText().error(
            "from test | mv_expand body | keep body | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after KEEP")
        );
        fullText().error(
            "from test | STATS c = COUNT(id) BY category | rename c as total_categories | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after RENAME")
        );
        fullText().error(
            "from test | rename title as name | drop category | where " + functionInvocation,
            containsString("[" + functionName + "] function cannot be used after DROP")
        );
    }

    public void testFullTextFunctionsOnlyAllowedInWhere() throws Exception {
        checkFullTextFunctionsOnlyAllowedInWhere("MATCH", "match(title, \"Meditation\")", "function");
        checkFullTextFunctionsOnlyAllowedInWhere(":", "title:\"Meditation\"", "operator");
        checkFullTextFunctionsOnlyAllowedInWhere("QSTR", "qstr(\"Meditation\")", "function");
        checkFullTextFunctionsOnlyAllowedInWhere("KQL", "kql(\"Meditation\")", "function");
        checkFullTextFunctionsOnlyAllowedInWhere("MATCH_PHRASE", "match_phrase(title, \"Meditation\")", "function");
        checkFullTextFunctionsOnlyAllowedInWhere("KNN", "knn(vector, [0, 1, 2])", "function");
    }

    private void checkFullTextFunctionsOnlyAllowedInWhere(String functionName, String functionInvocation, String functionType)
        throws Exception {
        fullText().error(
            "from test | eval y = " + functionInvocation,
            containsString(
                "["
                    + functionName
                    + "] "
                    + functionType
                    + " is only supported in WHERE and STATS commands or in EVAL within score(.) function"
            )
        );
        fullText().error(
            "from test | sort " + functionInvocation + " asc",
            containsString("[" + functionName + "] " + functionType + " is only supported in WHERE and STATS commands")

        );
        fullText().error(
            "from test | stats max_id = max(id) by " + functionInvocation,
            containsString("[" + functionName + "] " + functionType + " is only supported in WHERE and STATS commands")
        );
        if ("KQL".equals(functionName) || "QSTR".equals(functionName)) {
            fullText().error(
                "row a = " + functionInvocation,
                containsString(
                    "["
                        + functionName
                        + "] "
                        + functionType
                        + " is only supported in WHERE and STATS commands or in EVAL within score(.) function"
                )
            );
        }
    }

    public void testFullTextFunctionsDisjunctions() {
        checkWithFullTextFunctionsDisjunctions("match(title, \"Meditation\")");
        checkWithFullTextFunctionsDisjunctions("title : \"Meditation\"");
        checkWithFullTextFunctionsDisjunctions("qstr(\"title: Meditation\")");
        checkWithFullTextFunctionsDisjunctions("kql(\"title: Meditation\")");
        checkWithFullTextFunctionsDisjunctions("match_phrase(title, \"Meditation\")");
        checkWithFullTextFunctionsDisjunctions("knn(vector, [1, 2, 3])");
    }

    private void checkWithFullTextFunctionsDisjunctions(String functionInvocation) {

        // Disjunctions with non-pushable functions - scoring
        fullText().query("from test | where " + functionInvocation + " or length(title) > 10");
        fullText().query("from test | where match(title, \"Meditation\") or (" + functionInvocation + " and length(title) > 10)");
        fullText().query(
            "from test | where (" + functionInvocation + " and length(title) > 0) or (match(title, \"Meditation\") and length(title) > 10)"
        );

        // Disjunctions with non-pushable functions - no scoring
        fullText().query("from test | where " + functionInvocation + " or length(title) > 10");
        fullText().query("from test | where match(title, \"Meditation\") or (" + functionInvocation + " and length(title) > 10)");
        fullText().query(
            "from test | where (" + functionInvocation + " and length(title) > 0) or (match(title, \"Meditation\") and length(title) > 10)"
        );

        // Disjunctions with full text functions - no scoring
        fullText().query("from test | where " + functionInvocation + " or match(title, \"Meditation\")");
        fullText().query("from test | where " + functionInvocation + " or not match(title, \"Meditation\")");
        fullText().query("from test | where (" + functionInvocation + " or match(title, \"Meditation\")) and length(title) > 10");
        fullText().query("from test | where (" + functionInvocation + " or match(title, \"Meditation\")) and match(body, \"Smith\")");
        fullText().query("from test | where " + functionInvocation + " or (match(title, \"Meditation\") and match(body, \"Smith\"))");

        // Disjunctions with full text functions - scoring
        fullText().query("from test metadata _score | where " + functionInvocation + " or match(title, \"Meditation\")");
        fullText().query("from test metadata _score | where " + functionInvocation + " or not match(title, \"Meditation\")");
        fullText().query(
            "from test metadata _score | where (" + functionInvocation + " or match(title, \"Meditation\")) and length(title) > 10"
        );
        fullText().query(
            "from test metadata _score | where (" + functionInvocation + " or match(title, \"Meditation\")) and match(body, \"Smith\")"
        );
        fullText().query(
            "from test metadata _score | where " + functionInvocation + " or (match(title, \"Meditation\") and match(body, \"Smith\"))"
        );
    }

    public void testFullTextFunctionsWithNonBooleanFunctions() {
        checkFullTextFunctionsWithNonBooleanFunctions("MATCH", "match(title, \"Meditation\")", "function");
        checkFullTextFunctionsWithNonBooleanFunctions(":", "title:\"Meditation\"", "operator");
        checkFullTextFunctionsWithNonBooleanFunctions("QSTR", "qstr(\"title: Meditation\")", "function");
        checkFullTextFunctionsWithNonBooleanFunctions("KQL", "kql(\"title: Meditation\")", "function");
        checkFullTextFunctionsWithNonBooleanFunctions("MATCH_PHRASE", "match_phrase(title, \"Meditation\")", "function");
        checkFullTextFunctionsWithNonBooleanFunctions("KNN", "knn(vector, [1, 2, 3])", "function");
    }

    private void checkFullTextFunctionsWithNonBooleanFunctions(String functionName, String functionInvocation, String functionType) {
        if (functionType.equals("operator") == false) {
            // The following tests are only possible for functions from a parsing perspective
            fullText().error(
                "from test | where " + functionInvocation + " is not null",
                equalTo(
                    "1:19: Invalid condition ["
                        + functionInvocation
                        + " is not null]. ["
                        + functionName
                        + "] "
                        + functionType
                        + " can't be used with ISNOTNULL"
                )
            );
            fullText().error(
                "from test | where " + functionInvocation + " is null",
                equalTo(
                    "1:19: Invalid condition ["
                        + functionInvocation
                        + " is null]. ["
                        + functionName
                        + "] "
                        + functionType
                        + " can't be used with ISNULL"
                )
            );
            fullText().error(
                "from test | where " + functionInvocation + " in (\"hello\", \"world\")",
                equalTo(
                    "1:19: Invalid condition ["
                        + functionInvocation
                        + " in (\"hello\", \"world\")]. ["
                        + functionName
                        + "] "
                        + functionType
                        + " can't be used with IN"
                )
            );
        }
        fullText().error(
            "from test | where coalesce(" + functionInvocation + ", " + functionInvocation + ")",
            equalTo(
                "1:19: Invalid condition [coalesce("
                    + functionInvocation
                    + ", "
                    + functionInvocation
                    + ")]. ["
                    + functionName
                    + "] "
                    + functionType
                    + " can't be used with COALESCE"
            )
        );
        fullText().error(
            "from test | where concat(" + functionInvocation + ", \"a\")",
            equalTo(
                "1:19: argument of [concat("
                    + functionInvocation
                    + ", \"a\")] must be [string], found value ["
                    + functionInvocation
                    + "] type [boolean]"
            )
        );
    }

    public void testFullTextFunctionsTargetsExistingField() throws Exception {
        testFullTextFunctionTargetsExistingField("match(title, \"Meditation\")");
        testFullTextFunctionTargetsExistingField("title : \"Meditation\"");
        testFullTextFunctionTargetsExistingField("match_phrase(title, \"Meditation\")");
        testFullTextFunctionTargetsExistingField("knn(vector, [0, 1, 2], 10)");
    }

    private void testFullTextFunctionTargetsExistingField(String functionInvocation) throws Exception {
        defaultAnalyzer().error("from test | keep emp_no | where " + functionInvocation, containsString("Unknown column"));
    }

    public void testFullTextFunctionsAfterSimpleRename() throws Exception {
        fullText().query("from test | rename title as name | where match(name, \"Meditation\")");
        fullText().query("from test | rename title as name | where name : \"Meditation\"");
        fullText().query("from test | rename title as name | where match_phrase(name, \"Meditation\")");
    }

    public void testFullTextFunctionsAfterChainedRename() throws Exception {
        fullText().query("from test | rename title as x | rename x as name | where match(name, \"Meditation\")");
        fullText().query("from test | rename title as x, x as name | where match(name, \"Meditation\")");
        fullText().query(
            "from test | rename title as name, body as description"
                + " | where match(name, \"Meditation\") and match_phrase(description, \"long text\")"
        );
    }

    public void testFullTextFunctionsAfterRenameShadowingAndSwap() throws Exception {
        fullText().query("from test | rename body as title | where match(title, \"Meditation\")");
        fullText().query("from test | rename title as tmp, body as title, tmp as body | where match(body, \"Meditation\")");
    }

    public void testFullTextFunctionsAfterRenameWithInterveningCommands() throws Exception {
        fullText().query("from test | rename title as name | keep name, body | where match(name, \"Meditation\")");
        fullText().query("from test | rename title as name | sort name | where match(name, \"Meditation\")");
        fullText().query("from test | rename title as name | eval x = 1 | where match(name, \"Meditation\")");
        fullText().query("from test | rename title as name | where match(name::keyword, \"Meditation\")");
    }

    public void testFullTextFunctionsRejectEvalColumns() throws Exception {
        // match and : support runtime search and can operate on EVAL columns
        fullText().query("from test | eval name = title | where match(name, \"Meditation\")");
        fullText().query("from test | eval name = title | where name : \"Meditation\"");
        // match_phrase supports runtime search on text EVAL columns
        fullText().query("from test | eval name = title | where match_phrase(name, \"Meditation\")");
    }

    public void testFullTextFunctionsRejectRenamedNonIndexFields() throws Exception {
        // MATCH supports runtime search and can operate on renamed non-index fields
        fullText().query("from test | eval text = concat(title, body) | rename text as content | where match(content, \"Meditation\")");
        fullText().query("from test | eval name = title | rename name as x | where match(x, \"Meditation\")");
        fullText().query("from test | grok body \"%{WORD:extracted}\" | rename extracted as x | where match(x, \"Meditation\")");
        fullText().query("from test | dissect title \"%{extracted}\" | rename extracted as x | where match(x, \"Meditation\")");
        fullText().query("from test | eval text = substring(title, 1) | rename text as x | rename x as y | where match(y, \"Meditation\")");

        // MATCH_PHRASE supports runtime search on renamed text and keyword expressions (concat, grok, dissect and
        // substring all produce keyword)
        fullText().query("from test | eval name = title | rename name as x | where match_phrase(x, \"Meditation\")");
        fullText().query(
            "from test | eval text = concat(title, body) | rename text as content | where match_phrase(content, \"Meditation\")"
        );
        fullText().query("from test | grok body \"%{WORD:extracted}\" | rename extracted as x | where match_phrase(x, \"Meditation\")");
        fullText().query("from test | dissect title \"%{extracted}\" | rename extracted as x | where match_phrase(x, \"Meditation\")");
        fullText().query(
            "from test | eval text = substring(title, 1) | rename text as x | rename x as y | where match_phrase(y, \"Meditation\")"
        );
    }

    public void testConditionalFunctionsWithMixedNumericTypes() {
        for (String functionName : List.of("coalesce", "greatest", "least")) {
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(languages, height)",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(languages, height)] must be [integer], found value [height] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(languages.long, height)",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(languages.long, height)] must be [long], found value [height] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(salary, languages.long)",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(salary, languages.long)] must be [integer], found value [languages.long] type [long]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(languages.short, height)",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(languages.short, height)] must be [integer], found value [height] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(languages.byte, height)",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(languages.byte, height)] must be [integer], found value [height] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(languages, height.float)",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(languages, height.float)] must be [integer], found value [height.float] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(languages, height.scaled_float)",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(languages, height.scaled_float)] must be [integer], "
                        + "found value [height.scaled_float] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(languages, height.half_float)",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(languages, height.half_float)] must be [integer], "
                        + "found value [height.half_float] type [double]"
                )
            );

            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(null, languages, height)",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, languages, height)] must be [integer], found value [height] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(null, languages.long, height)",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, languages.long, height)] must be [long], found value [height] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(null, salary, languages.long)",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, salary, languages.long)] must be [integer], "
                        + "found value [languages.long] type [long]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(null, languages.short, height)",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, languages.short, height)] must be [integer], found value [height] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(null, languages.byte, height)",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, languages.byte, height)] must be [integer], found value [height] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(null, languages, height.float)",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, languages, height.float)] must be [integer], "
                        + "found value [height.float] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(null, languages, height.scaled_float)",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, languages, height.scaled_float)] must be [integer], "
                        + "found value [height.scaled_float] type [double]"
                )
            );
            defaultAnalyzer().error(
                "from test | eval x = " + functionName + "(null, languages, height.half_float)",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, languages, height.half_float)] must be [integer], "
                        + "found value [height.half_float] type [double]"
                )
            );

            // counter
            tsdb().error(
                "FROM test | eval x = " + functionName + "(network.bytes_in, 0)",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(network.bytes_in, 0)] must be [counter_long], found value [0] type [integer]"
                )
            );

            tsdb().error(
                "FROM test | eval x = " + functionName + "(network.bytes_in, to_long(0))",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(network.bytes_in, to_long(0))] must be [counter_long], "
                        + "found value [to_long(0)] type [long]"
                )
            );
            tsdb().error(
                "FROM test | eval x = " + functionName + "(network.bytes_in, 0.0)",
                equalTo(
                    "1:22: second argument of ["
                        + functionName
                        + "(network.bytes_in, 0.0)] must be [counter_long], found value [0.0] type [double]"
                )
            );

            tsdb().error(
                "FROM test | eval x = " + functionName + "(null, network.bytes_in, 0)",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, network.bytes_in, 0)] must be [counter_long], found value [0] type [integer]"
                )
            );

            tsdb().error(
                "FROM test | eval x = " + functionName + "(null, network.bytes_in, to_long(0))",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, network.bytes_in, to_long(0))] must be [counter_long], "
                        + "found value [to_long(0)] type [long]"
                )
            );
            tsdb().error(
                "FROM test | eval x = " + functionName + "(null, network.bytes_in, 0.0)",
                equalTo(
                    "1:22: third argument of ["
                        + functionName
                        + "(null, network.bytes_in, 0.0)] must be [counter_long], found value [0.0] type [double]"
                )
            );
        }

        // case, a subset tests of coalesce/greatest/least
        defaultAnalyzer().error(
            "from test | eval x = case(languages == 1, salary, height)",
            equalTo("1:22: third argument of [case(languages == 1, salary, height)] must be [integer], found value [height] type [double]")
        );
        tsdb().error(
            "FROM test | eval x = case(name == \"a\", network.bytes_in, 0)",
            equalTo(
                "1:22: third argument of [case(name == \"a\", network.bytes_in, 0)] must be [counter_long], found value [0] type [integer]"
            )
        );
    }

    public void testConditionalFunctionsWithSupportedNonNumericTypes() {
        for (String functionName : List.of("greatest", "least")) {
            // Keyword
            defaultAnalyzer().query("from test | eval x = " + functionName + "(\"a\", \"b\")");
            defaultAnalyzer().query("from test | eval x = " + functionName + "(first_name, last_name)");
            defaultAnalyzer().query("from test | eval x = " + functionName + "(first_name, \"b\")");

            // Text
            // Note: In ESQL text fields are not optimized for sorting/aggregation but Greatest/Least should work if they implement
            // BytesRefEvaluator
            fullText().query("from test | eval x = " + functionName + "(title, \"b\")");

            // IP
            defaultAnalyzer().query("from test | eval x = " + functionName + "(to_ip(\"127.0.0.1\"), to_ip(\"127.0.0.2\"))");

            // Version
            defaultAnalyzer().query("from test | eval x = " + functionName + "(to_version(\"1.0.0\"), to_version(\"1.1.0\"))");

            // Date
            defaultAnalyzer().query("from test | eval x = " + functionName + "(\"2023-01-01\" :: datetime, \"2023-01-02\" :: datetime)");
            defaultAnalyzer().query(
                "from test | eval x = " + functionName + "(\"2023-01-01\" :: date_nanos, \"2023-01-02\" :: date_nanos)"
            );
        }
    }

    public void testToDatePeriodTimeDurationInInvalidPosition() {
        // arithmetic operations in eval
        defaultAnalyzer().error(
            "row x = \"2024-01-01\"::datetime | eval y = 3 months + 5 days",
            equalTo("1:39: EVAL does not support type [date_period] as the return data type of expression [3 months + 5 days]")
        );

        defaultAnalyzer().error(
            "row x = \"2024-01-01\"::datetime | eval y = \"3 months\"::date_period + \"5 days\"::date_period",
            equalTo(
                "1:39: EVAL does not support type [date_period] as the return data type of expression "
                    + "[\"3 months\"::date_period + \"5 days\"::date_period]"
            )
        );

        defaultAnalyzer().error(
            "row x = \"2024-01-01\"::datetime | eval y = 3 hours + 5 minutes",
            equalTo("1:39: EVAL does not support type [time_duration] as the return data type of expression [3 hours + 5 minutes]")
        );

        defaultAnalyzer().error(
            "row x = \"2024-01-01\"::datetime | eval y = \"3 hours\"::time_duration + \"5 minutes\"::time_duration",
            equalTo(
                "1:39: EVAL does not support type [time_duration] as the return data type of expression "
                    + "[\"3 hours\"::time_duration + \"5 minutes\"::time_duration]"
            )
        );

        // where
        defaultAnalyzer().error(
            "row x = \"3 days\" | where \"3 days\"::date_period == to_dateperiod(\"3 days\")",
            equalTo(
                "1:26: first argument of [\"3 days\"::date_period == to_dateperiod(\"3 days\")] must be "
                    + "[boolean, cartesian_point, cartesian_shape, date_nanos, date_range, datetime, dense_vector, double, "
                    + "double_range, exponential_histogram, flattened, geo_point, geo_shape, geohash, geohex, geotile, histogram, "
                    + "integer, ip, keyword, long, tdigest, text, unsigned_long or version], "
                    + "found value [\"3 days\"::date_period] type [date_period]"
            )
        );

        defaultAnalyzer().error(
            "row x = \"3 days\" | where \"3 hours\"::time_duration <= to_timeduration(\"3 hours\")",
            equalTo(
                "1:26: first argument of [\"3 hours\"::time_duration <= to_timeduration(\"3 hours\")] must be "
                    + "[date_nanos, datetime, double, integer, ip, keyword, long, text, unsigned_long or version], "
                    + "found value [\"3 hours\"::time_duration] type [time_duration]"
            )
        );

        defaultAnalyzer().error(
            "from test | where first_name <= to_timeduration(\"3 hours\")",
            equalTo(
                "1:19: second argument of [first_name <= to_timeduration(\"3 hours\")] must be "
                    + "[date_nanos, datetime, double, integer, ip, keyword, long, text, unsigned_long or version], "
                    + "found value [to_timeduration(\"3 hours\")] type [time_duration]"
            )
        );

        defaultAnalyzer().error(
            "from test | where first_name IN ( to_timeduration(\"3 hours\"), \"3 days\"::date_period)",
            equalTo(
                "1:19: 1st argument of [first_name IN ( to_timeduration(\"3 hours\"), \"3 days\"::date_period)] must be [keyword], "
                    + "found value [to_timeduration(\"3 hours\")] type [time_duration]"
            )
        );
    }

    public void testToDatePeriodToTimeDurationWithInvalidType() {
        defaultAnalyzer().error(
            "from test  | EVAL x = birth_date + 1.5::date_period",
            equalTo("1:36: argument of [1.5::date_period] must be [date_period or string], found value [1.5] type [double]")
        );
        defaultAnalyzer().error(
            "from test   | EVAL x = birth_date - to_timeduration(1)",
            equalTo("1:37: argument of [to_timeduration(1)] must be [time_duration or string], found value [1] type [integer]")
        );
        defaultAnalyzer().error(
            "from test  | EVAL x = 1.5, y = birth_date + x::date_period",
            equalTo("1:45: argument of [x::date_period] must be [date_period or string], found value [x] type [double]")
        );
        defaultAnalyzer().error(
            "from test   | EVAL x = 1, y = birth_date - to_timeduration(x)",
            equalTo("1:44: argument of [to_timeduration(x)] must be [time_duration or string], found value [x] type [integer]")
        );
        defaultAnalyzer().error(
            "from test  | EVAL x = \"2024-09-08\"::datetime, y = birth_date + x::date_period",
            equalTo("1:64: argument of [x::date_period] must be [date_period or string], found value [x] type [datetime]")
        );
        defaultAnalyzer().error(
            "from test   | EVAL x = \"2024-09-08\"::datetime, y = birth_date - to_timeduration(x)",
            equalTo("1:65: argument of [to_timeduration(x)] must be [time_duration or string], found value [x] type [datetime]")
        );
        defaultAnalyzer().error(
            "from test  | EVAL x = \"2024-09-08\"::ip, y = birth_date + x::date_period",
            equalTo("1:58: argument of [x::date_period] must be [date_period or string], found value [x] type [ip]")
        );
        defaultAnalyzer().error(
            "from test   | EVAL x = \"2024-09-08\"::ip, y = birth_date - to_timeduration(x)",
            equalTo("1:59: argument of [to_timeduration(x)] must be [time_duration or string], found value [x] type [ip]")
        );
    }

    public void testIntervalAsString() {
        // DateTrunc
        for (String interval : List.of("1 minu", "1 dy", "1.5 minutes", "0.5 days", "minutes 1", "day 5")) {
            defaultAnalyzer().error(
                "from test   | EVAL x = date_trunc(\"" + interval + "\", \"1991-06-26T00:00:00.000Z\")",
                containsString("1:35: Cannot convert string [" + interval + "] to [DATE_PERIOD or TIME_DURATION]")
            );
            defaultAnalyzer().error(
                "from test   | EVAL x = \"1991-06-26T00:00:00.000Z\", y = date_trunc(\"" + interval + "\", x::datetime)",
                containsString("1:67: Cannot convert string [" + interval + "] to [DATE_PERIOD or TIME_DURATION]")
            );
        }
        for (String interval : List.of("1", "0.5", "invalid")) {
            defaultAnalyzer().error(
                "from test   | EVAL x = date_trunc(\"" + interval + "\", \"1991-06-26T00:00:00.000Z\")",
                containsString(
                    "1:24: first argument of [date_trunc(\""
                        + interval
                        + "\", \"1991-06-26T00:00:00.000Z\")] must be [dateperiod or timeduration], found value [\""
                        + interval
                        + "\"] type [keyword]"
                )
            );
            defaultAnalyzer().error(
                "from test   | EVAL x = \"1991-06-26T00:00:00.000Z\", y = date_trunc(\"" + interval + "\", x::datetime)",
                containsString(
                    "1:56: first argument of [date_trunc(\""
                        + interval
                        + "\", x::datetime)] "
                        + "must be [dateperiod or timeduration], found value [\""
                        + interval
                        + "\"] type [keyword]"
                )
            );
        }

        // Bucket
        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(hire_date, \"1 yar\")",
            equalTo("1:52: Cannot convert string [1 yar] to [DATE_PERIOD or TIME_DURATION], error [Unexpected temporal unit: 'yar']")
        );
        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(hire_date, \"1 hur\")",
            equalTo("1:52: Cannot convert string [1 hur] to [DATE_PERIOD or TIME_DURATION], error [Unexpected temporal unit: 'hur']")
        );
        defaultAnalyzer().error(
            "from test | stats max = max(emp_no) by bucket(hire_date, \"1 mu\") | sort max ",
            equalTo("1:58: Cannot convert string [1 mu] to [DATE_PERIOD or TIME_DURATION], error [Unexpected temporal unit: 'mu']")
        );
        defaultAnalyzer().error(
            "from test | stats max(emp_no) by bucket(hire_date, \"1\")",
            equalTo(
                "1:34: second argument of [bucket(hire_date, \"1\")] must be [integral, date_period or time_duration], "
                    + "found value [\"1\"] type [keyword]"
            )
        );
        defaultAnalyzer().error(
            "from test | stats max = max(emp_no) by bucket(hire_date, \"1\") | sort max ",
            equalTo(
                "1:40: second argument of [bucket(hire_date, \"1\")] must be [integral, date_period or time_duration], "
                    + "found value [\"1\"] type [keyword]"
            )
        );
        defaultAnalyzer().error(
            "from test | eval x = emp_no, y = hire_date | stats max = max(x) by bucket(y, \"1\") | sort max ",
            equalTo(
                "1:68: second argument of [bucket(y, \"1\")] must be [integral, date_period or time_duration], "
                    + "found value [\"1\"] type [keyword]"
            )
        );
    }

    public void testCategorizeOnlyFirstGrouping() {
        defaultAnalyzer().query("FROM test | STATS COUNT(*) BY CATEGORIZE(first_name)");
        defaultAnalyzer().query("FROM test | STATS COUNT(*) BY cat = CATEGORIZE(first_name)");
        defaultAnalyzer().query("FROM test | STATS COUNT(*) BY CATEGORIZE(first_name), emp_no");
        defaultAnalyzer().query("FROM test | STATS COUNT(*) BY a = CATEGORIZE(first_name), b = emp_no");

        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY emp_no, CATEGORIZE(first_name)",
            equalTo("1:39: CATEGORIZE grouping function [CATEGORIZE(first_name)] can only be in the first grouping expression")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(first_name), CATEGORIZE(last_name)",
            equalTo("1:55: CATEGORIZE grouping function [CATEGORIZE(last_name)] can only be in the first grouping expression")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(first_name), CATEGORIZE(first_name)",
            equalTo("1:55: CATEGORIZE grouping function [CATEGORIZE(first_name)] can only be in the first grouping expression")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(first_name), emp_no, CATEGORIZE(last_name)",
            equalTo("1:63: CATEGORIZE grouping function [CATEGORIZE(last_name)] can only be in the first grouping expression")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(first_name), emp_no, CATEGORIZE(first_name)",
            equalTo("1:63: CATEGORIZE grouping function [CATEGORIZE(first_name)] can only be in the first grouping expression")
        );
    }

    public void testCategorizeNestedGrouping() {
        defaultAnalyzer().query("from test | STATS COUNT(*) BY CATEGORIZE(LENGTH(first_name)::string)");

        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY MV_COUNT(CATEGORIZE(first_name))",
            equalTo("1:40: CATEGORIZE grouping function [CATEGORIZE(first_name)] can't be used within other expressions")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(first_name)::datetime",
            equalTo("1:31: CATEGORIZE grouping function [CATEGORIZE(first_name)] can't be used within other expressions")
        );
    }

    public void testCategorizeWithinAggregations() {
        defaultAnalyzer().query("from test | STATS MV_COUNT(cat), COUNT(*) BY cat = CATEGORIZE(first_name)");
        defaultAnalyzer().query("from test | STATS MV_COUNT(CATEGORIZE(first_name)), COUNT(*) BY cat = CATEGORIZE(first_name)");
        defaultAnalyzer().query("from test | STATS MV_COUNT(CATEGORIZE(first_name)), COUNT(*) BY CATEGORIZE(first_name)");

        defaultAnalyzer().error(
            "FROM test | STATS COUNT(CATEGORIZE(first_name)) BY CATEGORIZE(first_name)",
            equalTo("1:25: cannot use CATEGORIZE grouping function [CATEGORIZE(first_name)] within an aggregation")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(cat) BY cat = CATEGORIZE(first_name)",
            equalTo("1:25: cannot reference CATEGORIZE grouping function [cat] within an aggregation")
        );
        defaultAnalyzer().error(
            "FROM test | STATS SUM(LENGTH(cat::keyword) + LENGTH(last_name)) BY cat = CATEGORIZE(first_name)",
            equalTo("1:30: cannot reference CATEGORIZE grouping function [cat] within an aggregation")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(`CATEGORIZE(first_name)`) BY CATEGORIZE(first_name)",
            equalTo("1:25: cannot reference CATEGORIZE grouping function [`CATEGORIZE(first_name)`] within an aggregation")
        );

        defaultAnalyzer().error(
            "FROM test | STATS MV_COUNT(CATEGORIZE(last_name)) BY CATEGORIZE(first_name)",
            equalTo("1:28: can only use grouping function [CATEGORIZE(last_name)] as part of the BY clause")
        );
    }

    public void testCategorizeWithFilteredAggregations() {
        defaultAnalyzer().query("FROM test | STATS COUNT(*) WHERE first_name == \"John\" BY CATEGORIZE(last_name)");
        defaultAnalyzer().query("FROM test | STATS COUNT(*) WHERE last_name == \"Doe\" BY CATEGORIZE(last_name)");

        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) WHERE CATEGORIZE(first_name) == \"John\" BY CATEGORIZE(last_name)",
            equalTo("1:34: can only use grouping function [CATEGORIZE(first_name)] as part of the BY clause")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) WHERE CATEGORIZE(last_name) == \"Doe\" BY CATEGORIZE(last_name)",
            equalTo("1:34: can only use grouping function [CATEGORIZE(last_name)] as part of the BY clause")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) WHERE category == \"Doe\" BY category = CATEGORIZE(last_name)",
            equalTo("1:34: cannot reference CATEGORIZE grouping function [category] within an aggregation filter")
        );
    }

    public void testCategorizeInvalidOptionsField() {
        assumeTrue("categorize options must be enabled", EsqlCapabilities.Cap.CATEGORIZE_OPTIONS.isEnabled());

        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, first_name)",
            equalTo("1:31: second argument of [CATEGORIZE(last_name, first_name)] must be a map expression, received [first_name]")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"blah\": 42 })",
            equalTo(
                "1:31: Invalid option [blah] in [CATEGORIZE(last_name, { \"blah\": 42 })], "
                    + "expected one of [analyzer, output_format, similarity_threshold]"
            )
        );
    }

    public void testMvInRangeInvalidOptions() {
        defaultAnalyzer().query("FROM test | WHERE mv_in_range(salary, 1, 2, { \"include_lower\": false })");
        defaultAnalyzer().error(
            "FROM test | WHERE mv_in_range(salary, 1, 2, { \"include_lowr\": false })",
            containsString("Invalid option [include_lowr]")
        );
        defaultAnalyzer().error(
            "FROM test | WHERE mv_in_range(salary, 1, 2, { \"include_lower\": \"banana\" })",
            containsString("Invalid option [include_lower]")
        );
        defaultAnalyzer().error(
            "FROM test | WHERE mv_in_range(salary, 1, 2, { \"include_lower\": null })",
            containsString("Invalid option [include_lower]")
        );
        defaultAnalyzer().error("FROM test | WHERE mv_in_range(salary, 1, 2, 5)", containsString("must be a map expression"));
    }

    public void testMvGreaterInvalidOptions() {
        defaultAnalyzer().query("FROM test | WHERE mv_greater(salary, 1, { \"include_bound\": true })");
        defaultAnalyzer().error(
            "FROM test | WHERE mv_greater(salary, 1, { \"include_bnd\": true })",
            containsString("Invalid option [include_bnd]")
        );
        defaultAnalyzer().error(
            "FROM test | WHERE mv_greater(salary, 1, { \"include_bound\": \"banana\" })",
            containsString("Invalid option [include_bound]")
        );
        defaultAnalyzer().error(
            "FROM test | WHERE mv_greater(salary, 1, { \"include_bound\": null })",
            containsString("Invalid option [include_bound]")
        );
        defaultAnalyzer().error("FROM test | WHERE mv_greater(salary, 1, 5)", containsString("must be a map expression"));
    }

    public void testMvLessInvalidOptions() {
        defaultAnalyzer().query("FROM test | WHERE mv_less(salary, 1, { \"include_bound\": true })");
        defaultAnalyzer().error(
            "FROM test | WHERE mv_less(salary, 1, { \"include_bnd\": true })",
            containsString("Invalid option [include_bnd]")
        );
        defaultAnalyzer().error(
            "FROM test | WHERE mv_less(salary, 1, { \"include_bound\": \"banana\" })",
            containsString("Invalid option [include_bound]")
        );
        defaultAnalyzer().error(
            "FROM test | WHERE mv_less(salary, 1, { \"include_bound\": null })",
            containsString("Invalid option [include_bound]")
        );
        defaultAnalyzer().error("FROM test | WHERE mv_less(salary, 1, 5)", containsString("must be a map expression"));
    }

    public void testMvLikePattern() {
        defaultAnalyzer().query("FROM test | WHERE mv_like(first_name, \"Ann*\")");
        // A non-string literal pattern is a type error at analysis. The constant/null/malformed/multivalue checks run
        // after constant folding, in postOptimizationVerification — see LogicalPlanOptimizerTests#testMvLike*.
        defaultAnalyzer().error(
            "FROM test | WHERE mv_like(first_name, 1)",
            containsString("second argument of [mv_like(first_name, 1)] must be [string], found value [1] type [integer]")
        );
    }

    public void testMvRLikePattern() {
        defaultAnalyzer().query("FROM test | WHERE mv_rlike(first_name, \"Ann.*\")");
        defaultAnalyzer().error(
            "FROM test | WHERE mv_rlike(first_name, 1)",
            containsString("second argument of [mv_rlike(first_name, 1)] must be [string], found value [1] type [integer]")
        );
    }

    public void testCategorizeOptionOutputFormat() {
        assumeTrue("categorize options must be enabled", EsqlCapabilities.Cap.CATEGORIZE_OPTIONS.isEnabled());

        defaultAnalyzer().query("FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"output_format\": \"regex\" })");
        defaultAnalyzer().query("FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"output_format\": \"REGEX\" })");
        defaultAnalyzer().query("FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"output_format\": \"tokens\" })");
        defaultAnalyzer().query("FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"output_format\": \"ToKeNs\" })");
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"output_format\": \"blah\" })",
            equalTo("1:31: invalid output format [blah], expecting one of [REGEX, TOKENS]")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"output_format\": 42 })",
            equalTo("1:31: invalid output format [42], expecting one of [REGEX, TOKENS]")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"output_format\": { \"a\": 123 } })",
            equalTo(
                "1:31: Invalid option [output_format] in [CATEGORIZE(last_name, { \"output_format\": { \"a\": 123 } })],"
                    + " expected a [KEYWORD] value"
            )
        );
    }

    public void testCategorizeOptionSimilarityThreshold() {
        assumeTrue("categorize options must be enabled", EsqlCapabilities.Cap.CATEGORIZE_OPTIONS.isEnabled());

        defaultAnalyzer().query("FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"similarity_threshold\": 1 })");
        defaultAnalyzer().query("FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"similarity_threshold\": 100 })");
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"similarity_threshold\": 0 })",
            equalTo("1:31: invalid similarity threshold [0], expecting a number between 1 and 100, inclusive")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"similarity_threshold\": 101 })",
            equalTo("1:31: invalid similarity threshold [101], expecting a number between 1 and 100, inclusive")
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"similarity_threshold\": \"blah\" })",
            equalTo(
                "1:31: Invalid option [similarity_threshold] in [CATEGORIZE(last_name, { \"similarity_threshold\": \"blah\" })], "
                    + "cannot cast [blah] to [integer]"
            )
        );
        defaultAnalyzer().error(
            "FROM test | STATS COUNT(*) BY CATEGORIZE(last_name, { \"similarity_threshold\": { \"aaa\": 123 } })",
            equalTo(
                "1:31: Invalid option [similarity_threshold] in [CATEGORIZE(last_name, { \"similarity_threshold\": { \"aaa\": 123 } })],"
                    + " expected a [INTEGER] value"
            )
        );
    }

    public void testStBufferInvalidOptions() {
        assumeTrue("st_buffer options must be enabled", EsqlCapabilities.Cap.ST_BUFFER_OPTIONS.isEnabled());

        // Unknown option name is rejected at analysis time and lists the accepted keys.
        defaultAnalyzer().error(
            "ROW geom = TO_GEOSHAPE(\"POINT(0 0)\") | EVAL b = ST_BUFFER(geom, 1, { \"foo\": 42 })",
            equalTo(
                "1:49: Invalid option [foo] in [ST_BUFFER(geom, 1, { \"foo\": 42 })], "
                    + "expected one of [endcap, join, mitre_limit, quad_segs]"
            )
        );
        // Wrong value type for a known option is rejected at analysis time.
        defaultAnalyzer().error(
            "ROW geom = TO_GEOSHAPE(\"POINT(0 0)\") | EVAL b = ST_BUFFER(geom, 1, { \"quad_segs\": \"eight\" })",
            equalTo(
                "1:49: Invalid option [quad_segs] in [ST_BUFFER(geom, 1, { \"quad_segs\": \"eight\" })], "
                    + "cannot cast [eight] to [integer]"
            )
        );
        defaultAnalyzer().error(
            "ROW geom = TO_GEOSHAPE(\"POINT(0 0)\") | EVAL b = ST_BUFFER(geom, 1, { \"mitre_limit\": \"big\" })",
            equalTo(
                "1:49: Invalid option [mitre_limit] in [ST_BUFFER(geom, 1, { \"mitre_limit\": \"big\" })], "
                    + "cannot cast [big] to [double]"
            )
        );
    }

    public void testCategorizeWithInlineStats() {
        assumeTrue("CATEGORIZE must be enabled", EsqlCapabilities.Cap.CATEGORIZE_V6.isEnabled());
        assumeTrue("INLINE STATS must be enabled", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        defaultAnalyzer().error(
            "FROM test | INLINE STATS COUNT(*) BY CATEGORIZE(last_name, { \"similarity_threshold\": 1 })",
            equalTo(
                "1:38: CATEGORIZE [CATEGORIZE(last_name, { \"similarity_threshold\": 1 })] is not yet supported with "
                    + "INLINE STATS [INLINE STATS COUNT(*) BY CATEGORIZE(last_name, { \"similarity_threshold\": 1 })]"
            )
        );

        defaultAnalyzer().error("""
            FROM test
            | INLINE STATS COUNT(*) BY c1 = CATEGORIZE(last_name, { "similarity_threshold": 1 }), c2 = CATEGORIZE(first_name)
            | INLINE STATS SUM(salary) BY c3 = CATEGORIZE(gender)
            """, equalTo("""
            3:36: CATEGORIZE [CATEGORIZE(gender)] is not yet supported with \
            INLINE STATS [INLINE STATS SUM(salary) BY c3 = CATEGORIZE(gender)]
            line 2:92: CATEGORIZE grouping function [CATEGORIZE(first_name)] can only be in the first grouping expression
            line 2:33: CATEGORIZE [CATEGORIZE(last_name, { "similarity_threshold": 1 })] is not yet supported with \
            INLINE STATS [INLINE STATS COUNT(*) BY c1 = CATEGORIZE(last_name, { "similarity_threshold": 1 }), \
            c2 = CATEGORIZE(first_name)]"""));
    }

    public void testChangePoint() {
        assumeTrue("change_point must be enabled", EsqlCapabilities.Cap.CHANGE_POINT.isEnabled());
        var airports = analyzer().addAirports().stripErrorPrefix(true);
        airports.error("FROM airports | CHANGE_POINT blahblah ON scalerank", equalTo("1:30: Unknown column [blahblah]"));
        airports.error("FROM airports | CHANGE_POINT scalerank ON blahblah", equalTo("1:43: Unknown column [blahblah]"));
        // TODO: nicer error message for missing default column "@timestamp"
        airports.error("FROM airports | CHANGE_POINT scalerank", equalTo("1:17: Unknown column [@timestamp]"));
    }

    public void testChangePointByUnknownColumn() {
        assumeTrue("change_point_by must be enabled", EsqlCapabilities.Cap.CHANGE_POINT_BY.isEnabled());
        var airports = analyzer().addAirports().stripErrorPrefix(true);
        airports.error("FROM airports | CHANGE_POINT scalerank ON scalerank BY blahblah", equalTo("1:56: Unknown column [blahblah]"));
    }

    public void testChangePointKeySortable() {
        assumeTrue("change_point must be enabled", EsqlCapabilities.Cap.CHANGE_POINT.isEnabled());
        for (DataType type : SORTABLE_TYPES) {
            defaultAnalyzer().query(Strings.format("ROW key=NULL::%s, value=0\n | CHANGE_POINT value ON key", type));
        }
        for (DataType type : UNSORTABLE_TYPES) {
            defaultAnalyzer().error(
                Strings.format("ROW key=NULL::%s, value=0\n | CHANGE_POINT value ON key", type),
                equalTo("2:26: CHANGE_POINT only supports sortable keys, found expression [key] type [" + type + "]")
            );
        }
    }

    public void testChangePointByGroupingSortable() {
        assumeTrue("change_point_by must be enabled", EsqlCapabilities.Cap.CHANGE_POINT_BY.isEnabled());
        for (DataType type : SORTABLE_TYPES) {
            defaultAnalyzer().query(Strings.format("ROW key=0, value=0, grp=NULL::%s\n | CHANGE_POINT value ON key BY grp", type));
        }
        for (DataType type : UNSORTABLE_TYPES) {
            defaultAnalyzer().error(
                Strings.format("ROW key=0, value=0, grp=NULL::%s\n | CHANGE_POINT value ON key BY grp", type),
                equalTo("2:33: CHANGE_POINT grouping only supports sortable values, found expression [grp] type [" + type + "]")
            );
        }
    }

    public void testChangePointValueNumeric() {
        assumeTrue("change_point must be enabled", EsqlCapabilities.Cap.CHANGE_POINT.isEnabled());
        List<DataType> numericTypes = List.of(DOUBLE, INTEGER, LONG, UNSIGNED_LONG);
        List<DataType> nonNumericTypes = EsqlCapabilities.Cap.SPATIAL_GRID_TYPES.isEnabled()
            ? List.of(
                BOOLEAN,
                CARTESIAN_POINT,
                CARTESIAN_SHAPE,
                DATE_NANOS,
                DATETIME,
                GEO_POINT,
                GEO_SHAPE,
                GEOHASH,
                GEOTILE,
                GEOHEX,
                IP,
                KEYWORD,
                VERSION
            )
            : List.of(BOOLEAN, CARTESIAN_POINT, CARTESIAN_SHAPE, DATE_NANOS, DATETIME, GEO_POINT, GEO_SHAPE, IP, KEYWORD, VERSION);
        for (DataType type : numericTypes) {
            defaultAnalyzer().query(Strings.format("ROW key=0, value=NULL::%s\n | CHANGE_POINT value ON key", type));
        }
        for (DataType type : nonNumericTypes) {
            defaultAnalyzer().error(
                Strings.format("ROW key=0, value=NULL::%s\n | CHANGE_POINT value ON key", type),
                equalTo("2:17: CHANGE_POINT only supports numeric values, found expression [value] type [" + type + "]")
            );
        }
        defaultAnalyzer().query("ROW key=0, value=NULL\n | CHANGE_POINT value ON key");
    }

    public void testSortByAggregate() {
        defaultAnalyzer().error(
            "ROW a = 1 | SORT count(*)",
            equalTo("1:18: aggregate function [count(*)] not allowed outside STATS command")
        );
        defaultAnalyzer().error(
            "ROW a = 1 | SORT to_string(count(*))",
            equalTo("1:28: aggregate function [count(*)] not allowed outside STATS command")
        );
        defaultAnalyzer().error(
            "ROW a = 1 | SORT 1 + max(a)",
            equalTo("1:22: aggregate function [max(a)] not allowed outside STATS command")
        );
        defaultAnalyzer().error(
            "FROM test | SORT count(*)",
            equalTo("1:18: aggregate function [count(*)] not allowed outside STATS command")
        );
        defaultAnalyzer().error(
            "FROM test | SORT present(gender)",
            equalTo("1:18: aggregate function [present(gender)] not allowed outside STATS command")
        );
    }

    public void testFilterByAggregate() {
        defaultAnalyzer().error(
            "ROW a = 1 | WHERE count(*) > 0",
            equalTo("1:19: aggregate function [count(*)] not allowed outside STATS command")
        );
        defaultAnalyzer().error(
            "ROW a = 1 | WHERE to_string(count(*)) IS NOT NULL",
            equalTo("1:29: aggregate function [count(*)] not allowed outside STATS command")
        );
        defaultAnalyzer().error(
            "ROW a = 1 | WHERE 1 + max(a) > 0",
            equalTo("1:23: aggregate function [max(a)] not allowed outside STATS command")
        );
        defaultAnalyzer().error(
            "FROM test | WHERE min(languages) > 2",
            equalTo("1:19: aggregate function [min(languages)] not allowed outside STATS command")
        );
        defaultAnalyzer().error(
            "FROM test | WHERE present(gender)",
            equalTo("1:19: aggregate function [present(gender)] not allowed outside STATS command")
        );
    }

    public void testDissectByAggregate() {
        defaultAnalyzer().error(
            "from test | dissect min(first_name) \"%{foo}\"",
            equalTo("1:21: aggregate function [min(first_name)] not allowed outside STATS command")
        );
        defaultAnalyzer().error(
            "from test | dissect avg(salary) \"%{foo}\"",
            equalTo("1:21: aggregate function [avg(salary)] not allowed outside STATS command")
        );
    }

    public void testGrokByAggregate() {
        defaultAnalyzer().error(
            "from test | grok max(last_name) \"%{WORD:foo}\"",
            equalTo("1:18: aggregate function [max(last_name)] not allowed outside STATS command")
        );
        defaultAnalyzer().error(
            "from test | grok sum(salary) \"%{WORD:foo}\"",
            equalTo("1:18: aggregate function [sum(salary)] not allowed outside STATS command")
        );
    }

    public void testAggregateInRow() {
        defaultAnalyzer().error("ROW a = 1 + count(*)", equalTo("1:13: aggregate function [count(*)] not allowed outside STATS command"));
        defaultAnalyzer().error("ROW a = avg(2)", equalTo("1:9: aggregate function [avg(2)] not allowed outside STATS command"));
        defaultAnalyzer().error(
            "ROW a = present(123)",
            equalTo("1:9: aggregate function [present(123)] not allowed outside STATS command")
        );
    }

    public void testLookupJoinDataTypeMismatch() {
        analyzerWithLanguagesLookup().query("FROM test | EVAL language_code = languages | LOOKUP JOIN languages_lookup ON language_code");

        analyzerWithLanguagesLookup().error(
            "FROM test | EVAL language_code = languages::keyword | LOOKUP JOIN languages_lookup ON language_code",
            equalTo(
                "1:87: JOIN left field [language_code] of type [KEYWORD] is incompatible with right field [language_code] of type [INTEGER]"
            )
        );
    }

    public void testLookupJoinExpressionAmbiguousRight() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()
        );
        String queryString = """
            from test
            | rename languages as language_code
            | lookup join languages_lookup ON salary == language_code
            """;

        analyzerWithLanguagesLookup().error(
            queryString,
            equalTo("Found ambiguous reference to [language_code]; matches any of [line 2:10 [language_code], line 3:15 [language_code]]")
        );
    }

    public void testLookupJoinExpressionRightNotPushable() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_WITH_FULL_TEXT_FUNCTION.isEnabled()
        );
        String queryString = """
            from test
            | rename languages as languages_left
            | lookup join languages_lookup ON languages_left == language_code and abs(salary) > 1000
            """;

        lookupJoinFullText().error(queryString, equalTo("3:71: Unsupported join filter expression:abs(salary) > 1000"));
    }

    public void testLookupJoinExpressionConstant() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_WITH_FULL_TEXT_FUNCTION.isEnabled()
        );
        String queryString = """
            from test
            | rename languages as languages_left
            | lookup join languages_lookup ON false and languages_left == language_code
            """;

        lookupJoinFullText().error(queryString, equalTo("3:35: Unsupported join filter expression:false"));
    }

    public void testLookupJoinExpressionTranslatableButFromLeft() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_WITH_FULL_TEXT_FUNCTION.isEnabled()
        );
        String queryString = """
            from test
            | rename languages as languages_left
            | lookup join languages_lookup ON languages_left == language_code and languages_left == "English"
            """;

        lookupJoinFullText().error(queryString, equalTo("3:71: Unsupported join filter expression:languages_left == \"English\""));
    }

    public void testLookupJoinExpressionTranslatableButMixedLeftRight() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_WITH_FULL_TEXT_FUNCTION.isEnabled()
        );
        String queryString = """
            from test
            | rename languages as languages_left
            | lookup join languages_lookup ON languages_left == language_code and CONCAT(languages_left, language_code) == "English"
            """;

        lookupJoinFullText().error(
            queryString,
            equalTo("3:71: Unsupported join filter expression:CONCAT(languages_left, language_code) == \"English\"")
        );
    }

    public void testLookupJoinExpressionComplexFormula() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_WITH_FULL_TEXT_FUNCTION.isEnabled()
        );
        String queryString = """
            from test
            | rename languages as languages_left
            | lookup join languages_lookup ON languages_left == language_code AND STARTSWITH(languages_left, language_code)
            """;

        lookupJoinFullText().error(
            queryString,
            equalTo("3:71: Unsupported join filter expression:STARTSWITH(languages_left, language_code)")
        );
    }

    public void testLookupJoinExpressionAmbiguousLeft() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()
        );
        String queryString = """
             from test
            | rename languages as language_name
            | lookup join languages_lookup ON language_name == language_code
            """;

        analyzerWithLanguagesLookup().error(
            queryString,
            equalTo("Found ambiguous reference to [language_name]; matches any of [line 2:10 [language_name], line 3:15 [language_name]]")
        );
    }

    public void testLookupJoinExpressionAmbiguousBoth() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()
        );
        String queryString = """
            from test
            | rename languages as language_code
            | lookup join languages_lookup ON language_code != language_code
            """;

        analyzerWithLanguagesLookup().error(
            queryString,
            equalTo("Found ambiguous reference to [language_code]; matches any of [line 2:10 [language_code], line 3:15 [language_code]]")
        );
    }

    public void testFullTextFunctionOptions() {
        checkOptionDataTypes(Match.ALLOWED_OPTIONS, "FROM test | WHERE match(title, \"Jean\", {\"%s\": %s})");
        checkOptionDataTypes(QueryString.ALLOWED_OPTIONS, "FROM test | WHERE QSTR(\"title: Jean\", {\"%s\": %s})");
        checkOptionDataTypes(MatchPhrase.ALLOWED_OPTIONS, "FROM test | WHERE MATCH_PHRASE(title, \"Jean\", {\"%s\": %s})");
        // similarity_function is left out: it only accepts the names of the similarity metrics, and only when knn
        // runs on a runtime expression, so a random keyword on an indexed field is an error rather than a success.
        // testKnnVectorSimilarityOption covers it instead.
        checkOptionDataTypes(
            Knn.ALLOWED_OPTIONS,
            "FROM test | WHERE KNN(vector, [0.1, 0.2, 0.3], {\"%s\": %s})",
            Set.of(Knn.SIMILARITY_FUNCTION_OPTION)
        );
        if (EsqlCapabilities.Cap.KQL_FUNCTION_OPTIONS.isEnabled()) {
            checkOptionDataTypes(Kql.ALLOWED_OPTIONS, "FROM test | WHERE KQL(\"title: Jean\", {\"%s\": %s})");
        }
    }

    /**
     * Every option documented in a full-text function's {@link MapParam} must be accepted by its {@code ALLOWED_OPTIONS},
     * otherwise the docs advertise an option that the verifier rejects.
     */
    public void testFullTextFunctionDocumentedOptionsAreAllowed() {
        Map<Class<?>, Map<String, DataType>> functions = Map.of(
            QueryString.class,
            QueryString.ALLOWED_OPTIONS,
            Match.class,
            Match.ALLOWED_OPTIONS,
            MatchPhrase.class,
            MatchPhrase.ALLOWED_OPTIONS,
            Kql.class,
            Kql.ALLOWED_OPTIONS,
            Knn.class,
            Knn.ALLOWED_OPTIONS
        );
        for (Map.Entry<Class<?>, Map<String, DataType>> function : functions.entrySet()) {
            Set<String> documented = new LinkedHashSet<>();
            for (Constructor<?> constructor : function.getKey().getConstructors()) {
                for (Parameter parameter : constructor.getParameters()) {
                    MapParam mapParam = parameter.getAnnotation(MapParam.class);
                    if (mapParam != null) {
                        for (MapParam.MapParamEntry entry : mapParam.params()) {
                            documented.add(entry.name());
                        }
                    }
                }
            }
            assertThat(function.getKey().getSimpleName() + " documents no options", documented.isEmpty(), equalTo(false));
            for (String option : documented) {
                assertThat(
                    "option [" + option + "] of " + function.getKey().getSimpleName() + " is documented but not allowed",
                    function.getValue().keySet(),
                    hasItem(option)
                );
            }
        }
    }

    public void testQueryStringFieldsOption() {
        fullText().query("FROM test | WHERE QSTR(\"Jean\", {\"fields\": [\"title\"]})");
        fullText().query("FROM test | WHERE QSTR(\"Jean\", {\"fields\": [\"title\", \"body\"]})");
        fullText().query("FROM test | WHERE QSTR(\"Jean\", {\"fields\": \"title\"})");
        fullText().query("FROM test | WHERE QSTR(\"Jean\", {\"fields\": [\"title^2\", \"bo*\"], \"default_operator\": \"AND\"})");
        // a null default_field is the same as none, as in the query_string query
        fullText().query("FROM test | WHERE QSTR(\"Jean\", {\"fields\": [\"title\"], \"default_field\": null})");

        fullText().error(
            "FROM test | WHERE QSTR(\"Jean\", {\"fields\": [\"title\"], \"default_field\": \"body\"})",
            containsString("cannot use option [fields] in conjunction with [default_field]")
        );
        fullText().error(
            "FROM test | WHERE QSTR(\"Jean\", {\"fields\": [\"title^high\"]})",
            allOf(containsString("Invalid option [fields]"), containsString("invalid boost in [title^high]"))
        );
        fullText().error(
            "FROM test | WHERE QSTR(\"Jean\", {\"fields\": [\"title^-1\"]})",
            allOf(containsString("Invalid option [fields]"), containsString("negative boost in [title^-1]"))
        );
        // -0.0 is negative too, matching how the query_string query checks boosts
        fullText().error(
            "FROM test | WHERE QSTR(\"Jean\", {\"fields\": [\"title^-0\"]})",
            allOf(containsString("Invalid option [fields]"), containsString("negative boost in [title^-0]"))
        );
        // Float.parseFloat accepts these, but Lucene's BoostQuery rejects a non-finite boost on the shard
        for (String boost : List.of("NaN", "Infinity", "1e39")) {
            fullText().error(
                "FROM test | WHERE QSTR(\"Jean\", {\"fields\": [\"title^" + boost + "\"]})",
                allOf(containsString("Invalid option [fields]"), containsString("invalid boost in [title^" + boost + "]"))
            );
        }
    }

    /**
     * The {@code similarity_function} option specifies the metric knn compares vectors with, but only on the runtime
     * search path - an indexed field is compared with the similarity from its mapping, so accepting the option
     * there would silently ignore it. The accepted values are the {@link VectorSimilarityMetric} names; the runtime
     * path itself is covered by knn-runtime-function.csv-spec, which can turn the pragma gating it on.
     */
    public void testKnnVectorSimilarityOption() {
        for (VectorSimilarityMetric metric : VectorSimilarityMetric.values()) {
            fullText().error(
                "FROM test | WHERE KNN(vector, [0.1, 0.2, 0.3], {\"similarity_function\": \""
                    + metric.name().toLowerCase(Locale.ROOT)
                    + "\"})",
                containsString(
                    "[KNN] option [similarity_function] is only supported when [vector] is a non-index-mapped field or expression"
                )
            );
        }

        // An unknown metric fails on the option value itself, before the plan is ever verified
        fullText().error(
            "FROM test | WHERE KNN(vector, [0.1, 0.2, 0.3], {\"similarity_function\": \"v_cosine\"})",
            allOf(
                containsString("Invalid option [similarity_function]"),
                containsString("expected one of [cosine, dot_product, l2_norm, max_inner_product]")
            )
        );
    }

    private void checkOptionDataTypes(Map<String, DataType> allowedOptionsMap, String queryTemplate) {
        checkOptionDataTypes(allowedOptionsMap, queryTemplate, Set.of());
    }

    /**
     * Check all data types for available options. When conversion is not possible, checks that it's an error.
     *
     * @param skippedOptions options that constrain their value beyond its data type, so that a value of the right
     *                       type is not necessarily accepted; those need their own test
     */
    private void checkOptionDataTypes(Map<String, DataType> allowedOptionsMap, String queryTemplate, Set<String> skippedOptions) {
        DataType[] optionTypes = new DataType[] { INTEGER, LONG, FLOAT, DOUBLE, KEYWORD, BOOLEAN };
        for (Map.Entry<String, DataType> allowedOptions : allowedOptionsMap.entrySet()) {
            String optionName = allowedOptions.getKey();
            DataType optionType = allowedOptions.getValue();
            if (skippedOptions.contains(optionName)) {
                continue;
            }

            // Check every possible type for the option - we'll try to convert it to the expected type
            for (DataType currentType : optionTypes) {
                String optionValue = exampleValueForType(currentType);
                String queryOptionValue = optionValue;
                if (currentType == KEYWORD) {
                    queryOptionValue = "\"" + optionValue + "\"";
                }

                String query = String.format(Locale.ROOT, queryTemplate, optionName, queryOptionValue);
                try {
                    // Check conversion is possible
                    DataTypeConverter.convert(optionValue, optionType);
                    // If no exception was thrown, conversion is possible and should be done
                    fullText().query(query);
                } catch (InvalidArgumentException e) {
                    // Conversion is not possible, query should fail
                    fullText().error(
                        query,
                        allOf(
                            containsString("Invalid option [" + optionName + "]"),
                            containsString("cannot cast [" + optionValue + "] to [" + optionType.typeName() + "]")
                        )
                    );
                }
            }

            // MapExpression are not allowed as option values
            String query = String.format(Locale.ROOT, queryTemplate, optionName, "{ \"abc\": 123 }");

            fullText().error(query, containsString("Invalid option [" + optionName + "]"));
        }

        String errorQuery = String.format(Locale.ROOT, queryTemplate, "unknown_option", "\"any_value\"");
        fullText().error(errorQuery, containsString("Invalid option [unknown_option]"));
    }

    private static String exampleValueForType(DataType currentType) {
        return switch (currentType) {
            case BOOLEAN -> String.valueOf(randomBoolean());
            case INTEGER -> String.valueOf(randomIntBetween(0, 100000));
            case LONG -> String.valueOf(randomLong());
            case FLOAT -> String.valueOf(randomFloat());
            case DOUBLE -> String.valueOf(randomDouble());
            case KEYWORD -> randomAlphaOfLength(10);
            default -> throw new IllegalArgumentException("Unsupported option type: " + currentType);
        };
    }

    // Should pass eventually once we lift some restrictions on full text search functions.
    public void testFullTextFunctionCurrentlyUnsupportedBehaviour() throws Exception {
        testFullTextFunctionsCurrentlyUnsupportedBehaviour("match(title, \"Meditation\")");
        testFullTextFunctionsCurrentlyUnsupportedBehaviour("title : \"Meditation\"");
        testFullTextFunctionsCurrentlyUnsupportedBehaviour("match_phrase(title, \"Meditation\")");
    }

    private void testFullTextFunctionsCurrentlyUnsupportedBehaviour(String functionInvocation) throws Exception {
        fullText().error(
            "from test | stats max_salary = max(salary) by emp_no | where " + functionInvocation,
            containsString("Unknown column")
        );
    }

    public void testFullTextFunctionsNullArgs() throws Exception {
        checkFullTextFunctionNullArgs("match(title, null)", "second");
        checkFullTextFunctionAcceptsNullField("match(null, \"test\")");
        checkFullTextFunctionNullArgs("qstr(null)", "");
        checkFullTextFunctionNullArgs("kql(null)", "");
        checkFullTextFunctionNullArgs("match_phrase(title, null)", "second");
        checkFullTextFunctionAcceptsNullField("match_phrase(null, \"test\")");
        checkFullTextFunctionNullArgs("knn(vector, null)", "second");
        checkFullTextFunctionAcceptsNullField("knn(null, [0, 1, 2])");
    }

    private void checkFullTextFunctionNullArgs(String functionInvocation, String argOrdinal) throws Exception {
        fullText().error(
            "from test | where " + functionInvocation,
            containsString(argOrdinal + " argument of [" + functionInvocation + "] cannot be null, received [null]")
        );
    }

    private void checkFullTextFunctionAcceptsNullField(String functionInvocation) throws Exception {
        fullText().query("from test | where " + functionInvocation);
    }

    /**
     * FILLNULL never fails over a column it cannot fill, however the column was selected - it leaves the column alone
     * and warns. These all used to be verification errors. The warning text itself is asserted in fillnull.csv-spec,
     * which is the layer that can observe response-header warnings.
     */
    public void testFillNullUnfillableColumnIsNotAnError() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        // incompatible type, by name and by pattern
        defaultAnalyzer().query("FROM test | FILLNULL 0 ON first_name");
        defaultAnalyzer().query("FROM test | FILLNULL 0 ON first_nam*");
        defaultAnalyzer().query("FROM test | FILLNULL 0 ON emp_no, first_name, gender");
        // value out of range for the column
        defaultAnalyzer().query("FROM test | FILLNULL 9999999999999 ON emp_no");
        defaultAnalyzer().query("FROM test | FILLNULL 9999999999999 ON avg_worked_seconds, emp_no");
        // a fractional value would have to be rounded to fit an integral column
        defaultAnalyzer().query("FROM test | FILLNULL 2.7 ON emp_no");
        // unsigned_long is only ever compatible with unsigned_long
        defaultAnalyzer().query("ROW ul = null | EVAL ul = ul::unsigned_long | FILLNULL 7 ON ul");
        // a string that cannot be parsed into the column type
        defaultAnalyzer().query("ROW a = null | EVAL a = a::ip | FILLNULL \"not-an-ip\" ON a");
        defaultAnalyzer().query("ROW d = null | EVAL d = d::datetime | FILLNULL \"not-a-date\" ON d");
        // a string into a type strings are not implicitly cast to
        defaultAnalyzer().query("ROW i = 1 | FILLNULL \"x\" ON i");
        // a null-typed column can never be filled
        defaultAnalyzer().query("ROW a = null, b = 1 | FILLNULL \"x\" ON a");
    }

    public void testFillNullAllFieldsModeSkipsIncompatible() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().query("FROM test | FILLNULL 0 ON *");
    }

    public void testFillNullAllFieldsModeSkipsOutOfRangeValue() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().query("FROM test | FILLNULL 9999999999999 ON *");
    }

    public void testFillNullDuplicateFieldIsDeduped() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().query("FROM test | FILLNULL DEFAULT ON emp_no, emp_no");
    }

    public void testFillNullOverlappingFieldsAreDeduped() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().query("FROM test | FILLNULL DEFAULT ON emp_no, salary, emp_no, salary");
    }

    public void testFillNullFieldLimit() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM test | FILLNULL 0 ON *";
        int filled = filledColumns(defaultAnalyzer().query(query));
        assertThat(filled, greaterThan(1));
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(filled)).query(query);
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(filled - 1))
            .error(
                query,
                equalTo(
                    "1:13: "
                        + fillNullLimitError(filled, filled - 1)
                        + " Name only the columns that need filling instead of matching them with [*] or a pattern, or narrow the input"
                        + " with KEEP or DROP before the FILLNULL."
                )
            );
    }

    public void testFillNullFieldLimitCountsOnlyFilledColumns() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM test | FILLNULL 0 ON emp_no, first_name, salary";
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(2)).query(query);
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(1)).error(query, containsString("1:13: " + fillNullLimitError(2, 1)));
    }

    public void testFillNullFieldLimitIgnoresCommandsThatFillNothing() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(1)).query("FROM test | FILLNULL NULL ON *");
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(1)).query("FROM test | FILLNULL 0 ON first_name, last_name, gender");
    }

    public void testFillNullFieldLimitCountsEveryPatternMatch() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM test | FILLNULL 0 ON languages*";
        int filled = filledColumns(defaultAnalyzer().query(query));
        assertThat(filled, greaterThan(1));
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(filled)).query(query);
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(filled - 1))
            .error(query, containsString(fillNullLimitError(filled, filled - 1)));
    }

    public void testFillNullFieldLimitCountsColumnsBeforeTheyArePruned() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(2)).query("FROM test | KEEP emp_no, salary | FILLNULL 0 ON *");
        String keepAfter = "FROM test | FILLNULL 0 ON * | KEEP emp_no";
        int filled = filledColumns(defaultAnalyzer().query(keepAfter));
        assertThat(filled, greaterThan(2));
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(2)).error(keepAfter, containsString(fillNullLimitError(filled, 2)));
    }

    public void testFillNullFieldLimitIsQueryWide() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM test | FILLNULL 0 ON emp_no, salary | FILLNULL 1 ON languages";
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(3)).query(query);
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(2)).error(query, containsString("1:44: " + fillNullLimitError(3, 2)));
    }

    public void testFillNullFieldLimitCountsEachFillOfTheSameColumn() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM test | FILLNULL 0 ON emp_no | FILLNULL 1 ON emp_no";
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(2)).query(query);
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(1)).error(query, containsString("1:36: " + fillNullLimitError(2, 1)));
    }

    public void testFillNullFieldLimitCountsCommandBeforeForkInEveryBranch() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM test | FILLNULL 0 ON emp_no, salary | FORK (WHERE emp_no > 1) (WHERE emp_no < 1)";
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(4)).query(query);
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(3)).error(query, containsString(fillNullLimitError(4, 3)));
    }

    public void testFillNullFieldLimitCountsCommandAfterForkOnce() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM test | FORK (WHERE emp_no > 1) (WHERE emp_no < 1) | FILLNULL 0 ON emp_no, salary";
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(2)).query(query);
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(1)).error(query, containsString("1:58: " + fillNullLimitError(2, 1)));
    }

    public void testFillNullFieldLimitAddsUpForkBranches() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM test | FORK (FILLNULL 0 ON emp_no, salary) (FILLNULL 0 ON languages)";
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(3)).query(query);
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(2)).error(query, containsString(fillNullLimitError(3, 2)));
    }

    public void testFillNullFieldLimitCapsInSubqueryOnItsOwn() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM test | WHERE emp_no IN (FROM test | FILLNULL 0 ON emp_no, salary | KEEP emp_no) | FILLNULL 0 ON languages";
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(2)).query(query);
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(1)).error(query, containsString("1:42: " + fillNullLimitError(2, 1)));
    }

    public void testFillNullFieldLimitCapsNestedInSubqueriesOnTheirOwn() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM test | WHERE emp_no IN (FROM test | WHERE salary IN (FROM test | FILLNULL 0 ON emp_no, salary, languages"
            + " | KEEP salary) | FILLNULL 0 ON emp_no, salary | KEEP emp_no) | FILLNULL 0 ON languages";
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(3)).query(query);
        defaultAnalyzer().flags(EsqlFlags.withMaxFillNullFields(2)).error(query, containsString(fillNullLimitError(3, 2)));
    }

    public void testFillNullFieldLimitCountsView() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM v | FILLNULL 0 ON languages";
        TestAnalyzer analyzer = defaultAnalyzer().addView("v", "FROM test | FILLNULL 0 ON emp_no, salary");
        analyzer.flags(EsqlFlags.withMaxFillNullFields(3)).query(query);
        analyzer.flags(EsqlFlags.withMaxFillNullFields(2)).error(query, containsString(fillNullLimitError(3, 2)));
    }

    public void testFillNullFieldLimitCountsEveryViewReference() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        String query = "FROM (FROM v | WHERE emp_no > 1), (FROM v | WHERE emp_no < 1)";
        TestAnalyzer analyzer = defaultAnalyzer().addView("v", "FROM test | FILLNULL 0 ON emp_no, salary");
        analyzer.flags(EsqlFlags.withMaxFillNullFields(4)).query(query);
        analyzer.flags(EsqlFlags.withMaxFillNullFields(3)).error(query, containsString(fillNullLimitError(4, 3)));
    }

    private static int filledColumns(LogicalPlan plan) {
        return plan.collect(FillNull.class).stream().mapToInt(fillNull -> fillNull.fillAliases().size()).sum();
    }

    private static String fillNullLimitError(int filled, int limit) {
        return "FILLNULL would fill "
            + filled
            + " columns in this query, counting each FORK branch and view reference that runs one, exceeding the limit of "
            + limit
            + " set by the [esql.query.max_fillnull_fields] cluster setting.";
    }

    public void testFillNullOnNullTypedColumnPassesVerification() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().query("ROW a = null, b = 1 | FILLNULL \"x\" ON a");
    }

    public void testFillNullWithStringImplicitlyCastToDatePasses() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().query("ROW d = null | EVAL d = d::datetime | FILLNULL \"2025-04-11T00:00:00.000Z\" ON d");
    }

    public void testFillNullWithStringImplicitlyCastToIpPasses() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().query("ROW a = null | EVAL a = a::ip | FILLNULL \"1.2.3.4\" ON a");
    }

    public void testFillNullWithStringImplicitlyCastToVersionPasses() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().query("ROW a = null | EVAL a = a::version | FILLNULL \"1.2.3\" ON a");
    }

    public void testFillNullWithStringImplicitlyCastToBooleanPasses() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().query("ROW a = null | EVAL a = a::boolean | FILLNULL \"true\" ON a");
    }

    public void testFillNullWithStringImplicitlyCastToDateNanosPasses() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().query("ROW d = null | EVAL d = d::date_nanos | FILLNULL \"2025-04-11T00:00:00.000Z\" ON d");
    }

    public void testFillNullStarMixedWithNameIsAllFieldsMode() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        // `first_name` is a keyword an integer value cannot fill. It is skipped and warned about either way; co-listing
        // `*` only changes which columns are in scope, never whether the query succeeds.
        defaultAnalyzer().query("FROM test | FILLNULL 0 ON *, first_name");
    }

    public void testFillNullStarMixedWithUnknownNameReportsUnknownColumn() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        // A co-listed name is still resolved, so a typo is reported like in any other command - but the lenient
        // all-fields contract means no [FILLNULL] fillability error is added on top.
        for (String query : List.of("FROM test | FILLNULL 0 ON *, does_not_exist", "FROM test | FILLNULL 0 ON does_not_exist, *")) {
            defaultAnalyzer().error(query, allOf(containsString("Unknown column [does_not_exist]"), not(containsString("[FILLNULL]"))));
        }
    }

    public void testFillNullStarMixedWithPatternMatchingNothingIsError() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().error(
            "FROM test | FILLNULL 0 ON no_such_prefix_*, *",
            allOf(containsString("No matches found for pattern [no_such_prefix_*]"), not(containsString("[FILLNULL]")))
        );
    }

    public void testFillNullPatternMatchingNothingIsError() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        defaultAnalyzer().error("FROM test | FILLNULL 0 ON no_such_prefix_*", containsString("No matches found for pattern"));
    }

    public void testFillNullThenFullTextOnFilledFieldIsRuntimeSearch() throws Exception {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        fullText().query("from test | FILLNULL \"\" ON title | where match(title, \"data\")");
        fullText().query("from test | FILLNULL \"\" ON title | where title : \"data\"");
    }

    public void testFillNullThenToTextAnalyzerOnAFilledColumn() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        fullText().query("from test | FILLNULL \"x\" ON title | eval t = to_text(title, {\"analyzer\": \"whitespace\"})");
        fullText().query("from test | rename title as m | FILLNULL \"x\" ON m | eval t = to_text(m, {\"analyzer\": \"whitespace\"})");
    }

    public void testFillNullThenFullTextAfterLimitIsRuntimeSearch() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        fullText().query("from test | limit 10 | FILLNULL \"\" ON title | where match(title, \"data\")");
        fullText().query("from test | mv_expand title | FILLNULL \"\" ON title | where title : \"data\"");
    }

    public void testFillNullThenFullTextOnAFilledLookupFieldIsRuntimeSearch() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        fullText().addLanguagesLookup().query("""
            from test
            | eval language_code = 1
            | lookup join languages_lookup on language_code
            | FILLNULL "" ON language_name
            | where match(language_name, "English")""");
        fullText().addLanguagesLookup().query("""
            from test
            | eval language_code = 1
            | lookup join languages_lookup on language_code
            | rename language_name as ln
            | FILLNULL "" ON ln
            | where match(ln, "English")""");
    }

    public void testFillNullThenTimeSeriesGroupingByAFilledMetric() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        tsdb().query(
            "TS test | FILLNULL 0 ON network.connections | STATS avg(rate(network.bytes_in)) BY bucket(@timestamp, 1 minute), "
                + "network.connections"
        );
    }

    public void testFullTextFunctionsInStats() {
        checkFullTextFunctionsInStats("match(title, \"Meditation\")");
        checkFullTextFunctionsInStats("title : \"Meditation\"");
        checkFullTextFunctionsInStats("qstr(\"title: Meditation\")");
        checkFullTextFunctionsInStats("kql(\"title: Meditation\")");
        checkFullTextFunctionsInStats("match_phrase(title, \"Meditation\")");
        checkFullTextFunctionsInStats("knn(vector, [0, 1, 2])");
    }

    /**
     * A full-text function in the filter of an aggregate function is evaluated by the aggregation, against the Lucene document
     * of each row. With more aggregate functions that don't share the filter it can't be turned into a {@code WHERE}, so it must
     * be rejected after the commands that make the aggregation run on rows no longer tied to a document.
     */
    public void testFullTextFunctionsInStatsFilterAfterCommands() {
        checkFullTextFunctionsInStatsFilterAfterCommands("MATCH", "function", "match(title, \"Meditation\")");
        checkFullTextFunctionsInStatsFilterAfterCommands(":", "operator", "title : \"Meditation\"");
        checkFullTextFunctionsInStatsFilterAfterCommands("QSTR", "function", "qstr(\"title: Meditation\")");
        checkFullTextFunctionsInStatsFilterAfterCommands("KQL", "function", "kql(\"title: Meditation\")");
        checkFullTextFunctionsInStatsFilterAfterCommands("MATCH_PHRASE", "function", "match_phrase(title, \"Meditation\")");
        checkFullTextFunctionsInStatsFilterAfterCommands("KNN", "function", "knn(vector, [0, 1, 2])");

        // QSTR and KQL have no field to tell that the rows are not read from an index
        for (String function : List.of("QSTR", "KQL")) {
            String stats = " | stats c = max(id) where " + function + "(\"title: Meditation\"), d = count(*)";
            String error = "[" + function + "] function cannot be used after ";
            fullText().error("row title = \"Meditation\", id = 1" + stats, containsString(error + "ROW"));
            // a filter shared by all the aggregate functions can be pushed into the branches, the optimized plan tells
            fullText().query("from test | fork (where id > 0) (where id > 1)" + stats);
        }
    }

    private void checkFullTextFunctionsInStatsFilterAfterCommands(String functionName, String functionType, String functionInvocation) {
        String stats = " | stats c = max(id) where " + functionInvocation + ", d = count(*)";
        String error = "[" + functionName + "] " + functionType + " cannot be used after ";
        String fieldName = "KNN".equals(functionName) ? "vector" : "title";

        fullText().error("from test | limit 10" + stats, containsString(error + "LIMIT"));
        fullText().error("from test | sort id | limit 10" + stats, containsString(error + "LIMIT"));
        fullText().error("from test | limit 1 by id" + stats, containsString(error + "LIMIT"));
        fullText().error("from test | stats id = max(id) by " + fieldName + stats, containsString(error + "STATS"));
        // a command that runs on the coordinator is left to the optimized plan: a filter can be pushed below some of them
        fullText().query("from test | change_point id on id" + stats);
        // the filter doesn't have to be the only one
        fullText().error(
            "from test | limit 10 | stats c = max(id) where " + functionInvocation + ", d = count(*) where id > 10",
            containsString(error + "LIMIT")
        );

        // these commands only stop a WHERE from being pushed to Lucene, the rows are still tied to their documents
        fullText().query("from test | mv_expand id" + stats);
        fullText().query("from test | eval x = id + 1" + stats);
        fullText().query("from test | keep id, title, vector" + stats);
        fullText().query("from test | where id > 10 | sort id" + stats);
        if (EsqlCapabilities.Cap.INLINE_STATS.isEnabled()) {
            fullText().query("from test | inline stats m = max(id) by category" + stats);
        }
    }

    public void testDecayArgs() {
        // First arg cannot be null
        fullText().error(
            "row origin = 10, scale = 10\n"
                + "| eval decay_result = decay(null, origin, scale, {\"offset\": 0, \"decay\": 0.5, \"type\": \"linear\"})",
            equalTo(
                "2:23: first argument of [decay(null, origin, scale, "
                    + "{\"offset\": 0, \"decay\": 0.5, \"type\": \"linear\"})] cannot be null, received [null]"
            )
        );

        // Second arg cannot be null
        defaultAnalyzer().error(
            "row value = 10, scale = 10\n"
                + "| eval decay_result = decay(value, null, scale, {\"offset\": 0, \"decay\": 0.5, \"type\": \"linear\"})",
            equalTo(
                "2:23: second argument of [decay(value, null, scale, "
                    + "{\"offset\": 0, \"decay\": 0.5, \"type\": \"linear\"})] cannot be null, received [null]"
            )
        );

        // Third arg cannot be null
        defaultAnalyzer().error(
            "row value = 10, origin = 10\n"
                + "| eval decay_result = decay(value, origin, null, {\"offset\": 0, \"decay\": 0.5, \"type\": \"linear\"})",
            equalTo(
                "2:23: third argument of [decay(value, origin, null, "
                    + "{\"offset\": 0, \"decay\": 0.5, \"type\": \"linear\"})] cannot be null, received [null]"
            )
        );

        // Offset value type
        defaultAnalyzer().error(
            "row value = 10, origin = 10, scale = 1\n"
                + "| eval decay_result = decay(value, origin, scale, {\"offset\": \"aaa\", \"decay\": 0.5, \"type\": \"linear\"})",
            equalTo("2:23: offset option has invalid type, expected [numeric], found [keyword]")
        );

        defaultAnalyzer().error(
            "row value =  TO_DATETIME(\"2023-01-01T00:00:00Z\"), origin =  TO_DATETIME(\"2023-01-01T00:00:00Z\")"
                + "| eval decay_result = decay(value, origin, 24 hours, {\"offset\": \"aaa\", \"decay\": 0.5, \"type\": \"linear\"})",
            equalTo("1:118: offset option has invalid type, expected [time_duration or date_period], found [keyword]")
        );

        defaultAnalyzer().error(
            "row value =  TO_CARTESIANPOINT(\"POINT(10 0)\"), origin = TO_CARTESIANPOINT(\"POINT(0 0)\")"
                + "| eval decay_result = decay(value, origin, 10.0, {\"offset\": \"aaa\", \"decay\": 0.5, \"type\": \"linear\"})",
            equalTo("1:110: offset option has invalid type, expected [numeric], found [keyword]")
        );

        // Type option value
        defaultAnalyzer().error(
            "row value = 10, origin = 10, scale = 1\n"
                + "| eval decay_result = decay(value, origin, scale, {\"offset\": 1, \"decay\": 0.5, \"type\": 123})",
            equalTo(
                "2:23: Invalid option [type] in "
                    + "[decay(value, origin, scale, {\"offset\": 1, \"decay\": 0.5, \"type\": 123})], allowed types [[KEYWORD]]"
            )
        );

        defaultAnalyzer().error(
            "row value = 10, origin = 10, scale = 1\n"
                + "| eval decay_result = decay(value, origin, scale, {\"offset\": 1, \"decay\": 0.5, \"type\": \"foobar\"})",
            equalTo("2:23: type option has invalid value, expected one of [gauss, linear, exp], found [\"foobar\"]")
        );

        defaultAnalyzer().error(
            "row value = 10, origin = 10, scale = 1\n" + "| eval decay_result = decay(value, origin, scale, {\"type\": \"gaussian\"})",
            equalTo("2:23: type option has invalid value, expected one of [gauss, linear, exp], found [\"gaussian\"]")
        );

        // Origin must have the same spatial type as the value
        defaultAnalyzer().error(
            "row value = TO_GEOPOINT(\"POINT(1 1)\")\n"
                + "| eval decay_result = decay(value, TO_CARTESIANPOINT(\"POINT(1 1)\"), \"100km\")",
            equalTo(
                "2:23: second argument of [decay(value, TO_CARTESIANPOINT(\"POINT(1 1)\"), \"100km\")] must be [geo_point], "
                    + "found value [TO_CARTESIANPOINT(\"POINT(1 1)\")] type [cartesian_point]"
            )
        );

        defaultAnalyzer().error(
            "row value = TO_CARTESIANPOINT(\"POINT(1 1)\")\n" + "| eval decay_result = decay(value, TO_GEOPOINT(\"POINT(1 1)\"), 100.0)",
            equalTo(
                "2:23: second argument of [decay(value, TO_GEOPOINT(\"POINT(1 1)\"), 100.0)] must be [cartesian_point], "
                    + "found value [TO_GEOPOINT(\"POINT(1 1)\")] type [geo_point]"
            )
        );
    }

    private void checkFullTextFunctionsInStats(String functionInvocation) {
        fullText().query("from test | stats c = max(id) where " + functionInvocation);
        fullText().query("from test | stats c = max(id) where " + functionInvocation + " or length(title) > 10");
        fullText().query("from test metadata _score |  where " + functionInvocation + " | stats c = max(_score)");
        fullText().query("from test metadata _score |  where " + functionInvocation + " or length(title) > 10 | stats c = max(_score)");

        fullText().error(
            "from test metadata _score | stats c = max(_score) where " + functionInvocation,
            containsString("cannot use _score aggregations with a WHERE filter in a STATS command")
        );
        fullText().error(
            "from test metadata _score | stats c = weighted_avg(id, _score) where " + functionInvocation,
            containsString("cannot use _score aggregations with a WHERE filter in a STATS command")
        );
    }

    public void testVectorSimilarityFunctionsNullArgs() throws Exception {
        checkVectorFunctionsNullArgs("v_cosine(null, vector)");
        checkVectorFunctionsNullArgs("v_cosine(vector, null)");
        checkVectorFunctionsNullArgs("v_dot_product(null, vector)");
        checkVectorFunctionsNullArgs("v_dot_product(vector, null)");
        checkVectorFunctionsNullArgs("v_l1_norm(null, vector)");
        checkVectorFunctionsNullArgs("v_l1_norm(vector, null)");
        checkVectorFunctionsNullArgs("v_l2_norm(null, vector)");
        checkVectorFunctionsNullArgs("v_l2_norm(vector, null)");
        checkVectorFunctionsNullArgs("v_hamming(null, vector)");
        checkVectorFunctionsNullArgs("v_hamming(vector, null)");
        if (EsqlCapabilities.Cap.MAGNITUDE_SCALAR_VECTOR_FUNCTION.isEnabled()) {
            checkVectorFunctionsNullArgs("v_magnitude(null)");
        }
    }

    public void testFullTextFunctionsWithSemanticText() {
        checkFullTextFunctionsWithSemanticText("knn(semantic, [0, 1, 2])");
        checkFullTextFunctionsWithSemanticText("match(semantic, \"hello world\")");
        checkFullTextFunctionsWithSemanticText("semantic:\"hello world\"");
    }

    private void checkFullTextFunctionsWithSemanticText(String functionInvocation) {
        fullText().query("from test | where " + functionInvocation);
    }

    public void testToIPInvalidOptions() {
        String query = "ROW result = to_ip(\"127.0.0.1\", 123)";
        defaultAnalyzer().error(
            query,
            containsString("second argument of [to_ip(\"127.0.0.1\", 123)] must be a map expression, received [123]")
        );

        query = "ROW result = to_ip(\"127.0.0.1\", { \"leading_zeros\": { \"foo\": \"bar\" } })";
        defaultAnalyzer().error(query, containsString("Invalid option [leading_zeros]"));

        query = "ROW result = to_ip(\"127.0.0.1\", { \"leading_zeros\": \"abcdef\" })";
        defaultAnalyzer().error(query, containsString("Illegal leading_zeros [abcdef]"));
    }

    public void testInvalidTBucketCalls() {
        defaultAnalyzer().error(
            "from test | stats max(emp_no) by tbucket(1 hour)",
            equalTo("1:34: [tbucket(1 hour)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );
        sampleData().error(
            "from test | stats max(event_duration) by tbucket()",
            ParsingException.class,
            equalTo("1:42: error building [tbucket]: expects between one and four arguments")
        );
        sampleData().error(
            "from test | stats max(event_duration) by tbucket(\"@tbucket\", 1 hour)",
            equalTo(
                "1:42: argument of [tbucket(\"@tbucket\", 1 hour)] must be [integer, date_period or time_duration],"
                    + " found value [\"@tbucket\"] type [keyword]"
            )
        );
        sampleData().error(
            "from test | stats max(event_duration) by tbucket(1 hr)",
            ParsingException.class,
            equalTo("1:50: Unexpected temporal unit: 'hr'")
        );
        sampleData().error(
            "from test | stats max(event_duration) by tbucket(\"1\")",
            equalTo(
                "1:42: argument of [tbucket(\"1\")] must be [integer, date_period or time_duration], found value [\"1\"] type [keyword]"
            )
        );
        sampleData().error(
            "from test | stats max(event_duration) by tbucket(3)",
            equalTo(
                "1:42: numeric bucket count in [tbucket(3)] requires [from] and [to] parameters"
                    + " or a `@timestamp` range in the query filter"
            )
        );
        sampleData().error(
            "from test | stats max(event_duration) by tbucket(3, \"2023-01-01T00:00:00Z\")",
            equalTo("1:42: [from] and [to] in [tbucket(3, \"2023-01-01T00:00:00Z\")] must both be provided or both omitted")
        );
        sampleData().error(
            "from test | stats max(event_duration) by tbucket(1 hour, \"2023-01-01T00:00:00Z\", \"2023-12-31T00:00:00Z\")",
            equalTo(
                "1:42: [from] and [to] in [tbucket(1 hour, \"2023-01-01T00:00:00Z\", \"2023-12-31T00:00:00Z\")]"
                    + " cannot be used with a duration or period bucket size"
            )
        );

        /*
        To test unsupported @timestamp data type. In this case, we use a boolean as a type for the @timestamp field which is not supported
        by TBUCKET.
         */
        oddSampleData().error(
            "from test | stats max(event_duration) by tbucket(\"1 hour\")",
            equalTo(
                "1:42: implicit argument of [tbucket(\"1 hour\")] must be [date_nanos or datetime], found value [@timestamp] type [boolean]"
            )
        );
        for (String interval : List.of("1 minu", "1 dy", "1.5 minutes", "0.5 days", "minutes 1", "day 5")) {
            sampleData().error(
                "from test | stats max(event_duration) by tbucket(\"" + interval + "\")",
                containsString("1:50: Cannot convert string [" + interval + "] to [DATE_PERIOD or TIME_DURATION]")
            );
        }
        sampleData().error(
            "from test | stats max(event_duration) by tbucket(100)",
            equalTo(
                "1:42: numeric bucket count in [tbucket(100)] requires [from] and [to] parameters"
                    + " or a `@timestamp` range in the query filter"
            )
        );
    }

    public void testBucketOptionInsertEmptyBuckets_nestedBucketRejected() {
        defaultAnalyzer().error("""
            FROM test | STATS c = COUNT(*) BY b = SIN(BUCKET(salary, 10, 0, 100000, {"include_empty_buckets": true}))
            """, containsString("[include_empty_buckets] is only supported when [BUCKET] is used directly as a grouping key"));

        tsdb().error("""
            TS test | STATS SUM(RATE(network.bytes_in))
                      BY b = TO_LONG(TBUCKET(6, "2024-05-10T00:00:00Z", "2024-05-10T00:30:00Z", {"include_empty_buckets": true}))
            """, containsString("[include_empty_buckets] is only supported when [TBUCKET] is used directly as a grouping key"));
    }

    public void testBucketOptionInsertEmptyBuckets_inlineStatsRejected() {
        defaultAnalyzer().error("""
            FROM test | INLINE STATS c = COUNT(*) BY b = BUCKET(salary, 10, 0, 100000, {"include_empty_buckets": true})
            """, containsString("[include_empty_buckets] is not supported with [INLINE STATS]"));

        tsdb().error("""
            TS test | INLINE STATS c = COUNT(*)
                      BY b = TBUCKET(6, "2024-05-10T00:00:00Z", "2024-05-10T00:30:00Z", {"include_empty_buckets": true})
            """, containsString("[include_empty_buckets] is not supported with [INLINE STATS]"));
    }

    public void testFuse() {
        String queryPrefix = "from test metadata _score, _index, _id | fork (where true) (where true) | limit 100";

        defaultAnalyzer().query(queryPrefix + " | fuse");
        defaultAnalyzer().query(queryPrefix + " | fuse rrf");
        defaultAnalyzer().query(queryPrefix + " | fuse rrf with { \"rank_constant\": 123 } ");
        defaultAnalyzer().query(queryPrefix + " | fuse rrf with { \"weights\": { \"fork1\":  123 } }");
        defaultAnalyzer().query(queryPrefix + " | fuse rrf with { \"rank_constant\": 123, \"weights\": { \"fork1\":  123 } }");

        defaultAnalyzer().query(queryPrefix + " | fuse with { \"rank_constant\": 123 } ");
        defaultAnalyzer().query(queryPrefix + " | fuse with { \"weights\": { \"fork1\":  123 } }");
        defaultAnalyzer().query(queryPrefix + " | fuse with { \"rank_constant\": 123, \"weights\": { \"fork1\":  123 } }");

        defaultAnalyzer().query(queryPrefix + " | fuse linear");
        defaultAnalyzer().query(queryPrefix + " | fuse linear with { \"normalizer\": \"minmax\" } ");
        defaultAnalyzer().query(queryPrefix + " | fuse linear with { \"weights\": { \"fork1\":  123 } }");

        defaultAnalyzer().query(queryPrefix + " | fuse linear score by _score with { \"normalizer\": \"minmax\" } ");
        defaultAnalyzer().query(
            queryPrefix + " | eval new_score = _score + 1 | fuse linear score by new_score with { \"normalizer\": \"minmax\" } "
        );
        defaultAnalyzer().query(queryPrefix + " | fuse linear group by _fork with { \"normalizer\": \"minmax\" } ");
        defaultAnalyzer().query(
            queryPrefix + " | eval new_fork = to_upper(_fork) | fuse linear group by new_fork with { \"normalizer\": \"minmax\" } "
        );
        defaultAnalyzer().query(queryPrefix + " | fuse linear key by _id,_index with { \"normalizer\": \"minmax\" } ");
        defaultAnalyzer().query(
            queryPrefix + " | eval new_id = concat(_id, _index) | fuse linear key by new_id with { \"normalizer\": \"minmax\" } "
        );
        defaultAnalyzer().query(
            queryPrefix + " | fuse linear score by _score key by _id, _index group by _fork with { \"normalizer\": \"minmax\" } "
        );

        defaultAnalyzer().error(queryPrefix + " | fuse rrf WITH { \"abc\": 123 }", containsString("unknown option [abc]"));

        defaultAnalyzer().error(
            queryPrefix + " | fuse rrf WITH { \"rank_constant\": \"a\" }",
            containsString("expected rank_constant to be numeric, got [\"a\"]")
        );

        defaultAnalyzer().error(
            queryPrefix + " | fuse rrf WITH { \"rank_constant\": { \"a\": 123 } }",
            containsString("expected rank_constant to be a literal")
        );

        defaultAnalyzer().error(
            queryPrefix + " | fuse rrf WITH { \"rank_constant\": -123 }",
            containsString("expected rank_constant to be positive, got [-123]")
        );

        defaultAnalyzer().error(
            queryPrefix + " | fuse rrf WITH { \"rank_constant\": 0 }",
            containsString("expected rank_constant to be positive, got [0]")
        );

        for (var fuseMethod : List.of("rrf", "linear")) {
            defaultAnalyzer().error(
                queryPrefix + " | fuse " + fuseMethod + " WITH { \"weights\": 123 }",
                containsString("expected weights to be a MapExpression")
            );

            defaultAnalyzer().error(
                queryPrefix + " | fuse " + fuseMethod + " WITH { \"weights\": { \"fork1\": \"a\" } }",
                containsString("expected weight to be numeric")
            );

            defaultAnalyzer().error(
                queryPrefix + " | fuse " + fuseMethod + " WITH { \"weights\": { \"fork1\": { \"a\": 123 } } }",
                containsString("expected weight to be a literal")
            );

            defaultAnalyzer().error(
                queryPrefix + " | fuse " + fuseMethod + " WITH { \"weights\": { \"fork1\": -123 } }",
                containsString("expected weight to be positive, got [-123]")
            );

            defaultAnalyzer().error(
                queryPrefix + " | fuse " + fuseMethod + " WITH { \"weights\": { \"fork1\": 1, \"fork2\": 0 } }",
                containsString("expected weight to be positive, got [0]")
            );
        }

        defaultAnalyzer().error(queryPrefix + " | fuse linear WITH { \"abc\": 123 }", containsString("unknown option [abc]"));

        defaultAnalyzer().error(
            queryPrefix + " | fuse linear WITH { \"normalizer\": 123 }",
            containsString("expected normalizer to be a string, got [123]")
        );

        defaultAnalyzer().error(
            queryPrefix + " | fuse linear WITH { \"normalizer\": { \"a\": 123 } }",
            containsString("expected normalizer to be a literal")
        );

        defaultAnalyzer().error(
            queryPrefix + " | fuse linear WITH { \"normalizer\": \"foo\" }",
            containsString("[\"foo\"] is not a valid normalizer")
        );

        defaultAnalyzer().error(queryPrefix + " | fuse linear SCORE BY foobar", containsString("Unknown column [foobar]"));

        defaultAnalyzer().error(queryPrefix + " | fuse linear GROUP BY foobar", containsString("Unknown column [foobar]"));

        defaultAnalyzer().error(queryPrefix + " | fuse linear KEY BY _id, foobar", containsString("Unknown column [foobar]"));

        defaultAnalyzer().error(
            queryPrefix + " | fuse linear SCORE BY first_name",
            containsString("expected SCORE BY column [first_name] to be DOUBLE, not KEYWORD")
        );

        defaultAnalyzer().error(
            queryPrefix + " | fuse linear GROUP BY _score",
            containsString("expected GROUP BY field [_score] to be KEYWORD or TEXT, not DOUBLE")
        );

        defaultAnalyzer().error(
            queryPrefix + " | fuse linear KEY BY _score",
            containsString("expected KEY BY field [_score] to be KEYWORD or TEXT, not DOUBLE")
        );

        defaultAnalyzer().error(
            "FROM test METADATA _index, _score, _id | EVAL _fork = \"fork1\" | FUSE",
            containsString("FUSE can only be used on a limited number of rows. Consider adding a LIMIT before FUSE.")
        );

        defaultAnalyzer().error(
            "FROM test METADATA _index, _score, _id | FORK (WHERE true) (WHERE true) | FUSE",
            containsString("FUSE can only be used on a limited number of rows. Consider adding a LIMIT before FUSE.")
        );

        defaultAnalyzer().error(
            "FROM test | LIMIT 10 | FUSE",
            equalTo(
                "1:24: FUSE requires a score column, default [_score] column not found.\n"
                    + "line 1:24: FUSE requires a column to group by, default [_fork] column not found.\n"
                    + "line 1:24: FUSE requires a key column, default [_id] column not found\n"
                    + "line 1:24: FUSE requires a key column, default [_index] column not found"
            )
        );

        defaultAnalyzer().error("""
            FROM (FROM test METADATA _index, _id, _score | EVAL label = "query1"),
                 (FROM test METADATA _index, _id, _score | EVAL label = "query2" | LIMIT 10)
            | FUSE GROUP BY label
            """, containsString("FUSE can only be used on a limited number of rows. Consider adding a LIMIT before FUSE."));
    }

    public void testNoMetricInStatsByClause() {
        tsdb().error(
            "TS test | STATS avg(rate(network.bytes_in)) BY bucket(@timestamp, 1 minute), host, round(network.connections)",
            equalTo(
                "1:90: cannot group by a metric field [network.connections] in a time-series aggregation. "
                    + "If you want to group by a metric field, use the FROM command instead of the TS command."
            )
        );
        tsdb().error(
            "TS test | STATS avg(rate(network.bytes_in)) BY bucket(@timestamp, 1 minute), host, network.bytes_in",
            equalTo(
                "1:84: cannot group by a metric field [network.bytes_in] in a time-series aggregation. "
                    + "If you want to group by a metric field, use the FROM command instead of the TS command."
            )
        );
        tsdb().error(
            "TS test | STATS avg(rate(network.bytes_in)) BY bucket(@timestamp, 1 minute), host, to_long(network.bytes_in)",
            equalTo(
                "1:92: cannot group by a metric field [network.bytes_in] in a time-series aggregation. "
                    + "If you want to group by a metric field, use the FROM command instead of the TS command."
            )
        );
    }

    public void testHistogramBucketRequiresMatchingPerSeriesAggregation() {
        analyzer().addIndex("exp_histo_sample", "exp_histo_sample-mappings.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .error(
                "TS exp_histo_sample | STATS count = COUNT(@timestamp) BY bucket = BUCKET(responseTime, 42)",
                containsString("histogram field [responseTime] used in BUCKET must also be aggregated in the same STATS command")
            );
        analyzer().addIndex("exp_histo_sample", "exp_histo_sample-mappings.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .error(
                "TS exp_histo_sample | STATS count = COUNT(responseTime, bucket), "
                    + "latest = COUNT(LAST_OVER_TIME(responseTime), bucket) BY bucket = BUCKET(responseTime, 42)",
                containsString("all uses of histogram field [responseTime] must have the same per-series aggregation")
            );
    }

    /**
     * Reproduces <a href="https://github.com/elastic/elasticsearch/issues/160364">#160364</a>.
     * <p>
     * The {@code bucket} argument of {@code COUNT(histogram, bucket)} is evaluated <em>after</em> the aggregation (the surrogate
     * turns it into {@code HISTOGRAM_FRACTION(HISTOGRAM_MERGE(histogram), bucket)} in an {@code EVAL} on top of the {@code STATS}),
     * so it must either be a constant or reference a grouping key; a {@code BUCKET(...)} passed inline is rejected, even if the
     * same {@code BUCKET(...)} is also a grouping key. Without this check the query used to slip through analysis and the
     * optimizer failed with {@code IllegalStateException: ... optimized incorrectly due to missing references [responseTime]}.
     */
    public void testHistogramBucketInCountMustBeGroupingKey() {
        analyzer().addIndex("exp_histo_sample", "exp_histo_sample-mappings.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .error(
                "TS exp_histo_sample | STATS occurrences = COUNT(responseTime, BUCKET(responseTime, 20))",
                equalTo("1:63: can only use grouping function [BUCKET(responseTime, 20)] as part of the BY clause")
            );
        analyzer().addIndex("exp_histo_sample", "exp_histo_sample-mappings.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .error(
                "FROM exp_histo_sample | STATS occurrences = COUNT(responseTime, BUCKET(responseTime, 20))",
                equalTo("1:65: can only use grouping function [BUCKET(responseTime, 20)] as part of the BY clause")
            );
        analyzer().addIndex("exp_histo_sample", "exp_histo_sample-mappings.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .error(
                "TS exp_histo_sample | STATS occurrences = COUNT(responseTime, BUCKET(responseTime, 20)) BY BUCKET(responseTime, 20)",
                equalTo("1:63: can only use grouping function [BUCKET(responseTime, 20)] as part of the BY clause")
            );
        // referencing the grouping key is the supported way
        analyzer().addIndex("exp_histo_sample", "exp_histo_sample-mappings.json", IndexMode.TIME_SERIES)
            .query("TS exp_histo_sample | STATS occurrences = COUNT(responseTime, b) BY b = BUCKET(responseTime, 20)");
    }

    public void testImplicitTimeSeriesAggregationOfUnsupportedType() {
        k8s().error(
            "TS k8s | STATS count(network.eth0.firmware_version) BY bucket(@timestamp, 1 minute)",
            equalTo(
                "1:22: argument of [implicit time-series aggregation function (LastOverTime) for network.eth0.firmware_version] "
                    + "must be [boolean, date, date_nanos, exponential_histogram, flattened, ip, string, tdigest "
                    + "or numeric except unsigned_long], found value [network.eth0.firmware_version] type [version]; "
                    + "to aggregate fields of other types, use the FROM command instead of the TS command"
            )
        );
    }

    public void testImplicitTimeSeriesAggregationOfBoolean() {
        tsdb().query("TS test | STATS count(bool_field) BY bucket(@timestamp, 1 minute)");
        tsdb().query("TS test | STATS last(bool_field, @timestamp) BY bucket(@timestamp, 1 minute)");
    }

    public void testSortInTimeSeries() {
        tsdb().error(
            "TS test | SORT host | STATS avg(last_over_time(network.connections))",
            equalTo(
                "1:11: sorting [SORT host] between the time-series source "
                    + "and the first aggregation [STATS avg(last_over_time(network.connections))] is not allowed"
            )
        );
        tsdb().error(
            "TS test | LIMIT 10 | STATS avg(network.connections)",
            equalTo(
                "1:11: limiting [LIMIT 10] the time-series source before the first aggregation "
                    + "[STATS avg(network.connections)] is not allowed; filter data with a WHERE command instead"
            )
        );
        tsdb().error("TS test | SORT host | LIMIT 10 | STATS avg(network.connections)", equalTo("""
            1:23: limiting [LIMIT 10] the time-series source \
            before the first aggregation [STATS avg(network.connections)] is not allowed; filter data with a WHERE command instead
            line 1:11: sorting [SORT host] between the time-series source \
            and the first aggregation [STATS avg(network.connections)] is not allowed"""));
    }

    public void testTimeSeriesStatsUnresolvedChildColumnReturnsError() {
        k8s().error(
            "TS k8s | RENAME nonexistent_src AS dummy | STATS avg(nonexistent_agg) BY tbucket = bucket(@timestamp, 1hour)",
            containsString("Unknown column [nonexistent_src]")
        );
    }

    public void testTimeSeriesStatsEnrichWithMissingPolicyFieldReturnsError() {
        analyzer().addK8s()
            .addEnrichPolicy(EnrichPolicy.MATCH_TYPE, "my_policy", "language_code", "test_idx", "mapping-languages.json")
            .stripErrorPrefix(true)
            .error(
                "TS k8s | ENRICH my_policy ON pod WITH @timestamp = nonexistent_enrich_field | STATS avg(nonexistent_agg)",
                containsString("Enrich field [nonexistent_enrich_field] not found in enrich policy [my_policy]")
            );
    }

    public void testTextEmbeddingFunctionInvalidQuery() {
        assertInvalidEmbeddingFirstArgument("TEXT_EMBEDDING", TEXT_EMBEDDING_INFERENCE_ID, TaskType.TEXT_EMBEDDING);
    }

    public void testTextEmbeddingFunctionInvalidInferenceId() {
        assertInvalidEmbeddingSecondArgument("TEXT_EMBEDDING");
    }

    public void testTextEmbeddingFunctionNonFoldableArguments() {
        defaultAnalyzer().addInferenceResolution(TEXT_EMBEDDING_INFERENCE_ID, TaskType.TEXT_EMBEDDING)
            .error(
                "from test | EVAL embedding = TEXT_EMBEDDING(first_name, ?)",
                equalTo("1:30: first argument of [TEXT_EMBEDDING(first_name, ?)] must be a constant, received [first_name]"),
                TEXT_EMBEDDING_INFERENCE_ID
            );

        defaultAnalyzer().error(
            "from test | EVAL embedding = TEXT_EMBEDDING(?, first_name)",
            equalTo("1:30: second argument of [TEXT_EMBEDDING(?, first_name)] must be a constant, received [first_name]"),
            "query text"
        );
    }

    public void testEmbeddingFunctionInvalidQuery() {
        assumeTrue("Embedding function must be enabled", EsqlCapabilities.Cap.EMBEDDING_FUNCTION.isEnabled());

        assertInvalidEmbeddingFirstArgument("EMBEDDING", EMBEDDING_INFERENCE_ID, TaskType.EMBEDDING);
    }

    public void testEmbeddingFunctionInvalidInferenceId() {
        assumeTrue("Embedding function must be enabled", EsqlCapabilities.Cap.EMBEDDING_FUNCTION.isEnabled());

        assertInvalidEmbeddingSecondArgument("EMBEDDING");
    }

    public void testEmbeddingFunctionNonFoldableArguments() {
        assumeTrue("Embedding function must be enabled", EsqlCapabilities.Cap.EMBEDDING_FUNCTION.isEnabled());
        defaultAnalyzer().addInferenceResolution(EMBEDDING_INFERENCE_ID, TaskType.EMBEDDING)
            .error(
                "from test | EVAL embedding = EMBEDDING(first_name, ?)",
                equalTo("1:30: first argument of [EMBEDDING(first_name, ?)] must be a constant, received [first_name]"),
                EMBEDDING_INFERENCE_ID
            );

        defaultAnalyzer().error(
            "from test | EVAL embedding = EMBEDDING(?, first_name)",
            equalTo("1:30: second argument of [EMBEDDING(?, first_name)] must be a constant, received [first_name]"),
            "query text"
        );

        defaultAnalyzer().addInferenceResolution(EMBEDDING_INFERENCE_ID, TaskType.EMBEDDING)
            .error(
                "row text = \"My text value\" | EVAL embedding = EMBEDDING(text, ?)",
                equalTo("1:47: first argument of [EMBEDDING(text, ?)] must be a constant, received [text]"),
                EMBEDDING_INFERENCE_ID
            );

        defaultAnalyzer().error(
            "row id = \"my-inference-id\" | EVAL embedding = EMBEDDING(?, id)",
            equalTo("1:47: second argument of [EMBEDDING(?, id)] must be a constant, received [id]"),
            "query text"
        );
    }

    private void assertInvalidEmbeddingFirstArgument(String functionName, String inferenceId, TaskType taskType) {
        defaultAnalyzer().addInferenceResolution(inferenceId, taskType)
            .error(
                "from test | EVAL embedding = " + functionName + "(null, ?)",
                equalTo("1:30: first argument of [" + functionName + "(null, ?)] cannot be null, received [null]"),
                inferenceId
            );
        defaultAnalyzer().addInferenceResolution(inferenceId, taskType)
            .error(
                "from test | EVAL embedding = " + functionName + "(42, ?)",
                equalTo("1:30: first argument of [" + functionName + "(42, ?)] must be [string], found value [42] type [integer]"),
                inferenceId
            );
    }

    private void assertInvalidEmbeddingSecondArgument(String functionName) {
        defaultAnalyzer().error(
            "from test | EVAL embedding = " + functionName + "(?, null)",
            equalTo("1:30: second argument of [" + functionName + "(?, null)] cannot be null, received [null]"),
            "query text"
        );

        defaultAnalyzer().error(
            "from test | EVAL embedding = " + functionName + "(?, 42)",
            equalTo("1:30: second argument of [" + functionName + "(?, 42)] must be [string], found value [42] type [integer]"),
            "query text"
        );
    }

    public void testEmbeddingFunctionOptions() {
        assumeTrue("Embedding function must be enabled", EsqlCapabilities.Cap.EMBEDDING_FUNCTION.isEnabled());

        // invalid type value
        TestAnalyzer analyzer = defaultAnalyzer().addInferenceResolution(EMBEDDING_INFERENCE_ID, TaskType.EMBEDDING);
        analyzer.error(
            "from test | EVAL embedding = EMBEDDING(?, ?, {\"type\": \"invalid_type\"})",
            equalTo(
                "1:30: Invalid options for EMBEDDING: Unrecognized type [invalid_type], "
                    + "must be one of [text, image, audio, video, pdf, html]"
            ),
            "query text",
            EMBEDDING_INFERENCE_ID
        );

        // html is a valid data type, but only for document extraction
        analyzer.error(
            "from test | EVAL embedding = EMBEDDING(?, ?, {\"type\": \"html\"})",
            equalTo("1:30: Invalid options for EMBEDDING: Unsupported type [html], must be one of [text, image, audio, video, pdf]"),
            "https://example.com/page.html",
            EMBEDDING_INFERENCE_ID
        );

        // invalid timeout value
        analyzer.error(
            "from test | EVAL embedding = EMBEDDING(?, ?, {\"timeout\": \"invalid\"})",
            containsString("1:30: Invalid options for EMBEDDING: failed to parse [invalid]"),
            "query text",
            EMBEDDING_INFERENCE_ID
        );
    }

    public void testEmbeddingLiteralValues() {
        assumeTrue("Embedding function must be enabled", EsqlCapabilities.Cap.EMBEDDING_FUNCTION.isEnabled());

        TestAnalyzer analyzer = defaultAnalyzer().addInferenceResolution(EMBEDDING_INFERENCE_ID, TaskType.EMBEDDING);
        analyzer.query("""
            from test
            | EVAL embedding = EMBEDDING(CONCAT("hello", "world"), ?)
            """, EMBEDDING_INFERENCE_ID);
        analyzer.query("""
            from test
            | EVAL embedding = EMBEDDING("My text value", CONCAT("embedding-", "inference-id"))
            """);
    }

    public void testInlineStatsInTSNotAllowed() {
        tsdb().error("TS test | INLINE STATS max(network.connections)", equalTo("""
            1:11: INLINE STATS [INLINE STATS max(network.connections)] \
            can only be used after STATS when used with TS command"""));

        tsdb().error("""
            TS test |
            INLINE STATS max(network.connections) |
            STATS max(max_over_time(network.connections)) BY host, time_bucket = bucket(@timestamp,1minute)""", equalTo("""
            2:1: INLINE STATS [INLINE STATS max(network.connections)] \
            can only be used after STATS when used with TS command"""));

        tsdb().error("TS test | INLINE STATS max_bytes=max(to_long(network.bytes_in)) BY host", equalTo("""
            1:11: INLINE STATS [INLINE STATS max_bytes=max(to_long(network.bytes_in)) BY host] \
            can only be used after STATS when used with TS command"""));

        tsdb().error("TS test | INLINE STATS max(60 * rate(network.bytes_in)), max(network.connections)", equalTo("""
            1:11: INLINE STATS [INLINE STATS max(60 * rate(network.bytes_in)), max(network.connections)] \
            can only be used after STATS when used with TS command"""));

        tsdb().error("TS test METADATA _tsid | INLINE STATS cnt = count_distinct(host) BY metricset", equalTo("""
            1:26: INLINE STATS [INLINE STATS cnt = count_distinct(host) BY metricset] \
            can only be used after STATS when used with TS command"""));

        tsdb().error("""
            TS test |
            INLINE STATS max_cost=max(last_over_time(network.connections)) BY host, time_bucket = bucket(@timestamp,1minute)""", equalTo("""
            2:1: INLINE STATS [INLINE STATS max_cost=max(last_over_time(network.connections)) \
            BY host, time_bucket = bucket(@timestamp,1minute)] \
            can only be used after STATS when used with TS command"""));

        tsdb().error(
            "TS test | INLINE STATS max_bytes=max(to_long(network.bytes_in)) BY host | SORT max_bytes DESC | keep max*, host",
            equalTo("""
                1:11: INLINE STATS [INLINE STATS max_bytes=max(to_long(network.bytes_in)) BY host] \
                can only be used after STATS when used with TS command""")
        );

        tsdb().error("TS test | INLINE STATS max(network.connections) | STATS max(network.connections) by host", equalTo("""
            1:11: INLINE STATS [INLINE STATS max(network.connections)] \
            can only be used after STATS when used with TS command"""));
    }

    public void testInlineStatsWithRateNotAllowed() {
        tsdb().error("TS test | INLINE STATS max(60 * rate(network.bytes_in)), max(network.connections)", equalTo("""
            1:11: INLINE STATS [INLINE STATS max(60 * rate(network.bytes_in)), max(network.connections)] \
            can only be used after STATS when used with TS command"""));

    }

    public void testLimitBeforeInlineStats_WithTS() {
        assumeTrue("LIMIT before INLINE STATS limitation check", EsqlCapabilities.Cap.FORBID_LIMIT_BEFORE_INLINE_STATS.isEnabled());
        k8s().error(
            "TS k8s | STATS m=max(network.eth0.tx) BY pod, cluster | LIMIT 5 | INLINE STATS max(m) BY pod",
            containsString(
                "1:67: INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                    + "but was [INLINE STATS max(m) BY pod] after [LIMIT 5] [@1:57]"
            )
        );
    }

    public void testLimitBeforeInlineStats_WithFork() {
        assumeTrue("LIMIT before INLINE STATS limitation check", EsqlCapabilities.Cap.FORBID_LIMIT_BEFORE_INLINE_STATS.isEnabled());
        defaultAnalyzer().error(
            "FROM test\n"
                + "| WHERE emp_no == 10048 OR emp_no == 10081\n"
                + "| FORK (EVAL a = CONCAT(first_name, \" \", emp_no::keyword, \" \", last_name)\n"
                + "        | GROK a \"%{WORD:x} %{WORD:y} %{WORD:z}\"\n"
                + "        | LIMIT 100)\n"
                + "       (EVAL b = CONCAT(last_name, \" \", emp_no::keyword, \" \", first_name)\n"
                + "        | GROK b \"%{WORD:x} %{WORD:y} %{WORD:z}\"\n"
                + "        | LIMIT 100)\n"
                + "| SORT _fork, emp_no"
                + "| INLINE STATS max_lang = MAX(languages) BY gender",
            containsString(
                "9:23: INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                    + "but was [INLINE STATS max_lang = MAX(languages) BY gender] after [LIMIT 100] [@5:11]"
            )
        );

        defaultAnalyzer().error(
            "FROM test\n"
                + "| KEEP emp_no, languages, gender\n"
                + "| FORK (WHERE emp_no == 10048 OR emp_no == 10081)\n"
                + "       (WHERE emp_no == 10081 OR emp_no == 10087)\n"
                + "| LIMIT 5"
                + "| INLINE STATS max_lang = MAX(languages) BY gender \n"
                + "| SORT emp_no, gender, _fork\n",
            containsString(
                "5:12: INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                    + "but was [INLINE STATS max_lang = MAX(languages) BY gender] after [LIMIT 5] [@5:3]"
            )
        );

        defaultAnalyzer().error(
            "FROM test\n"
                + "| KEEP emp_no, languages, gender\n"
                + "| FORK (WHERE emp_no == 10048 OR emp_no == 10081 | LIMIT 100)\n"
                + "       (WHERE emp_no == 10081 OR emp_no == 10087 | LIMIT 100)\n"
                + "| INLINE STATS max_lang = MAX(languages) BY gender \n"
                + "| SORT emp_no, gender, _fork\n"
                + "| LIMIT 5",
            containsString(
                "5:3: INLINE STATS cannot be used after an explicit or implicit LIMIT command,"
                    + " but was [INLINE STATS max_lang = MAX(languages) BY gender] after [LIMIT 100] [@3:52]"
            )
        );
    }

    public void testLimitBeforeInlineStats_WithFrom_And_Row() {
        assumeTrue("LIMIT before INLINE STATS limitation check", EsqlCapabilities.Cap.FORBID_LIMIT_BEFORE_INLINE_STATS.isEnabled());
        var sourceCommands = new String[] { "FROM test | ", "ROW salary=1,gender=\"M\",languages=1 | " };

        defaultAnalyzer().error(
            randomFrom(sourceCommands) + "LIMIT 5 | INLINE STATS max(salary) BY gender",
            containsString(
                "INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                    + "but was [INLINE STATS max(salary) BY gender] after [LIMIT 5] [@"
            )
        );

        defaultAnalyzer().error(
            randomFrom(sourceCommands) + "LIMIT 5 BY gender | INLINE STATS max(salary) BY gender",
            containsString(
                "INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                    + "but was [INLINE STATS max(salary) BY gender] after [LIMIT 5 BY gender] [@"
            )
        );

        defaultAnalyzer().error(
            randomFrom(sourceCommands) + "SORT languages | LIMIT 5 | INLINE STATS max(salary) BY gender",
            containsString(
                "INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                    + "but was [INLINE STATS max(salary) BY gender] after [LIMIT 5] [@"
            )
        );

        defaultAnalyzer().error(
            randomFrom(sourceCommands) + "INLINE STATS avg(salary) | LIMIT 5 | INLINE STATS max(salary) BY gender",
            containsString(
                "INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                    + "but was [INLINE STATS max(salary) BY gender] after [LIMIT 5] [@"
            )
        );

        defaultAnalyzer().error(
            randomFrom(sourceCommands) + "LIMIT 1 | LIMIT 2 | INLINE STATS avg(salary) | LIMIT 5 | INLINE STATS max(salary) BY gender",
            allOf(
                containsString(
                    "INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                        + "but was [INLINE STATS max(salary) BY gender] after [LIMIT 5] [@"
                ),
                containsString(
                    "INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                        + "but was [INLINE STATS avg(salary)] after [LIMIT 2] [@"
                )
            )
        );

        defaultAnalyzer().error(
            randomFrom(sourceCommands) + """
                EVAL x = 1
                | LIMIT 1
                | INLINE STATS avg(salary)
                | STATS m=max(languages) BY s=salary/10000
                | LIMIT 5
                | INLINE STATS max(s) BY m
                """,
            allOf(
                containsString(
                    "INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                        + "but was [INLINE STATS max(s) BY m] after [LIMIT 5] [@"
                ),
                containsString(
                    "INLINE STATS cannot be used after an explicit or implicit LIMIT command, "
                        + "but was [INLINE STATS avg(salary)] after [LIMIT 1] [@"
                )
            )
        );
    }

    /**
     * A {@code FORK} between the time-series source and the first aggregation is not supported. It used to fail later in the planner
     * with "optimized incorrectly due to missing references [_tsid]".
     * See <a href="https://github.com/elastic/elasticsearch/issues/160269">#160269</a>.
     */
    public void testForkBeforeTSStatsNotAllowed() {
        assumeTrue("requires FORK before TS STATS check", EsqlCapabilities.Cap.TS_FORK_BEFORE_STATS_NOT_SUPPORTED.isEnabled());
        tsdb().addK8s()
            .error(
                "TS k8s | FORK (WHERE cluster == \"prod\") (WHERE cluster != \"prod\") | STATS m = MAX(network.total_bytes_in) BY cluster",
                equalTo(
                    "1:10: fork [FORK (WHERE cluster == \"prod\") (WHERE cluster != \"prod\")] in the time-series before the first "
                        + "aggregation [STATS m = MAX(network.total_bytes_in) BY cluster] is not supported"
                )
            );

        for (String stats : List.of(
            "STATS r = SUM(RATE(network.total_bytes_in)) BY cluster",
            "STATS m = MAX(network.cost) BY WITHOUT(pod)"
        )) {
            tsdb().addK8s()
                .error(
                    "TS k8s METADATA _tsid | FORK (WHERE cluster == \"prod\") (WHERE cluster != \"prod\") | KEEP * | " + stats,
                    containsString("in the time-series before the first aggregation [" + stats + "] is not supported")
                );
        }

        // a FORK deeper below the aggregation, under other commands
        tsdb().addK8s().error("""
            TS k8s
            | WHERE network.cost > 0
            | EVAL c = TO_STRING(cluster)
            | FORK (WHERE c == "prod") (WHERE c != "prod")
            | EVAL d = 1
            | KEEP *
            | STATS m = MAX(network.cost) BY c""", containsString("4:3: fork [FORK (WHERE c == \"prod\") (WHERE c != \"prod\")]"));

        // a FORK on the main side of an IN subquery
        tsdb().addK8s().error("""
            TS k8s
            | FORK (WHERE cluster == "prod") (WHERE cluster != "prod")
            | WHERE cluster IN (TS k8s | STATS m = MAX(network.cost) BY cluster | KEEP cluster)
            | STATS m = MAX(network.cost) BY cluster""", containsString("2:3: fork [FORK (WHERE cluster == \"prod\")"));

        // a FORK before the first aggregation of the TS query inside an IN subquery
        tsdb().addK8s().error("""
            TS k8s
            | WHERE cluster IN (TS k8s | FORK (WHERE pod == "one") (WHERE pod != "one") | STATS m = MAX(network.cost) BY cluster
                                | KEEP cluster)
            | STATS m = MAX(network.cost) BY cluster""", containsString("2:30: fork [FORK (WHERE pod == \"one\") (WHERE pod != \"one\")]"));

        // a FORK after the first aggregation, or with the aggregations inside its branches, is fine
        tsdb().addK8s().query("TS k8s | STATS m = MAX(network.total_bytes_in) BY cluster | FORK (WHERE m > 0) (WHERE m <= 0)");
        tsdb().addK8s().query("""
            TS k8s
            | FORK (STATS m = MAX(network.total_bytes_in) BY cluster) (STATS m = MIN(network.total_bytes_in) BY cluster)
            | STATS x = MAX(m) BY cluster""");

        // a FORK inside an IN subquery that is not time-series does not affect the main TS aggregation
        tsdb().addK8s().query("""
            TS k8s
            | WHERE cluster IN (FROM k8s | FORK (WHERE pod == "one") (WHERE pod != "one") | KEEP cluster)
            | STATS m = MAX(network.cost) BY cluster""");
    }

    /**
     * A {@code _tsid} can be loaded, kept, renamed and returned, but not passed to a function or operator or grouped on. This holds
     * under an alias too, and for both {@code FROM} and {@code TS}.
     */
    public void testTsidCanOnlyBeReturned() {
        String onlyReturned = ", values of type [_tsid] can only be returned";
        tsdb().addK8s()
            .error(
                "FROM k8s METADATA _tsid | STATS v = VALUES(_tsid)",
                equalTo("1:37: cannot use [_tsid] in [VALUES(_tsid)]" + onlyReturned)
            );
        tsdb().addK8s()
            .error(
                "TS k8s METADATA _tsid | STATS c = COUNT_DISTINCT(_tsid) BY cluster",
                equalTo("1:35: cannot use [_tsid] in [COUNT_DISTINCT(_tsid)]" + onlyReturned)
            );
        tsdb().addK8s()
            .error(
                "TS k8s METADATA _tsid | WHERE TO_BASE64(_tsid) IS NOT NULL",
                equalTo("1:31: cannot use [_tsid] in [TO_BASE64(_tsid)]" + onlyReturned)
            );
        tsdb().addK8s()
            .error(
                "TS k8s METADATA _tsid | STATS b = MAX(LAST_OVER_TIME(network.bytes_in)) BY _tsid",
                equalTo("1:76: cannot group by [_tsid]" + onlyReturned)
            );
        tsdb().addK8s().error("TS k8s METADATA _tsid | STATS BY s = _tsid", equalTo("1:34: cannot group by [s = _tsid]" + onlyReturned));
        tsdb().addK8s()
            .error(
                "TS k8s METADATA _tsid | EVAL s = _tsid | STATS b = MAX(LAST_OVER_TIME(network.bytes_in)) BY s",
                equalTo("1:93: cannot group by [s]" + onlyReturned)
            );
        tsdb().addK8s()
            .error("FROM k8s METADATA _tsid | RENAME _tsid AS s | STATS BY s", equalTo("1:56: cannot group by [s]" + onlyReturned));
        tsdb().addK8s()
            .error("FROM k8s METADATA _tsid | INLINE STATS c = COUNT(*) BY _tsid", equalTo("1:56: cannot group by [_tsid]" + onlyReturned));

        // sorting keeps its own error
        tsdb().addK8s().error("FROM k8s METADATA _tsid | SORT _tsid", equalTo("1:32: cannot sort on _tsid"));

        // returning _tsid, under its own name or another one, is fine
        tsdb().addK8s().query("FROM k8s METADATA _tsid | KEEP _tsid, cluster");
        tsdb().addK8s().query("TS k8s METADATA _tsid | EVAL s = _tsid | RENAME s AS series | KEEP series");
        tsdb().addK8s().query("TS k8s METADATA _tsid | STATS b = MAX(LAST_OVER_TIME(network.bytes_in)) BY cluster");
    }

    public void testMvExpandBeforeTSStatsNotAllowed() {
        tsdb().error("TS test | MV_EXPAND name | STATS max(network.connections)", equalTo("""
            1:11: mv_expand [MV_EXPAND name] in the time-series before the first aggregation \
            [STATS max(network.connections)] is not allowed"""));

        tsdb().error("TS test | MV_EXPAND name | MV_EXPAND network.connections | STATS max(network.connections)", equalTo("""
            1:28: mv_expand [MV_EXPAND network.connections] in the time-series before the first aggregation \
            [STATS max(network.connections)] is not allowed
            line 1:11: mv_expand [MV_EXPAND name] in the time-series before the first aggregation \
            [STATS max(network.connections)] is not allowed"""));
    }

    public void testTRangeFailures() {
        tsdb().error("TS test | WHERE TRANGE(-1h) | KEEP @timestamp", equalTo("1:24: start_time_or_offset cannot be negative"));

        tsdb().error("TS test | WHERE TRANGE(\"2024-05-10T00:17:14.000Z\") | KEEP @timestamp", equalTo("""
            1:17: first argument of [TRANGE("2024-05-10T00:17:14.000Z")] must be [time_duration or date_period], \
            found value ["2024-05-10T00:17:14.000Z"] type [keyword]"""));

        tsdb().error("TS test | WHERE TRANGE(1 hour, 2 hours) | KEEP @timestamp", equalTo("""
            1:17: first argument of [TRANGE(1 hour, 2 hours)] must be [string, long, date or date_nanos], \
            found value [1 hour] type [time_duration]"""));

        tsdb().error("TS test | WHERE TRANGE(1715300236000, \"2024-05-10T00:17:14.000Z\") | KEEP @timestamp", equalTo("""
            1:17: second argument of [TRANGE(1715300236000, "2024-05-10T00:17:14.000Z")] must be [long], \
            found value ["2024-05-10T00:17:14.000Z"] type [keyword]"""));

        tsdb().error("TS test | WHERE TRANGE(\"2024-05-10T00:17:14.000Z\", 1 hour) | KEEP @timestamp", equalTo("""
            1:17: second argument of [TRANGE("2024-05-10T00:17:14.000Z", 1 hour)] must be [keyword], \
            found value [1 hour] type [time_duration]"""));
    }

    /**
     * If there is explicit casting on fields with mix data types between subquery and main index {@code VerificationException} is thrown.
     */
    public void testMixedDataTypesInSubquery() {
        defaultAnalyzer().addDefaultIncompatible()
            .error(
                """
                    FROM test, (FROM test_mixed_types | WHERE languages > 0)
                    | WHERE emp_no > 10000
                    | SORT is_rehired, still_hired
                    """,
                allOf(
                    containsString("Column [emp_no] has conflicting data types in subqueries: [integer, long]"),
                    containsString("Column [is_rehired] has conflicting data types in subqueries: [boolean, keyword]"),
                    containsString("Column [still_hired] has conflicting data types in subqueries: [boolean, keyword]")
                )
            );
    }

    // LookupJoin on FTF after subquery is not supported, as join is not pushed down into subquery yet
    // FTF on the join(after subquery) on condition is not visible inside subquery yet. FTF after Fork fails with a similar error.
    public void testSubqueryInFromWithLookupJoinOnFullTextFunction() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_WITH_FULL_TEXT_FUNCTION.isEnabled()
        );
        lookupJoinFullText().addDefaultIncompatible().error("""
            FROM test, (FROM test_mixed_types
                                 | WHERE languages > 0
                                 | EVAL emp_no = emp_no::int
                                 | KEEP emp_no, languages)
            | LOOKUP JOIN languages_lookup ON languages == language_code AND MATCH(language_name,"English")
            | KEEP emp_no, languages, language_name
            """, containsString("5:3: [MATCH] function cannot be used after test, (FROM test_mixed_types"));
    }

    public void testChunkFunctionInvalidInputs() {
        fullText().error("from test | EVAL chunks = CHUNK(body, null)", equalTo("1:27: invalid chunking_settings, found [null]"));
        fullText().error(
            "from test | EVAL chunks = CHUNK(body, {\"strategy\": \"invalid\"})",
            equalTo("1:27: Invalid chunkingStrategy invalid")
        );
        fullText().error(
            "from test | EVAL chunks = CHUNK(body, {\"strategy\": \"sentence\", \"max_chunk_size\": 5, \"sentence_overlap\": 1})",
            equalTo(
                "1:27: Validation Failed: 1: [chunking_settings] Invalid value [5.0]. "
                    + "[max_chunk_size] must be greater than or equal to [20.0];"
            )
        );
        fullText().error(
            "from test | EVAL chunks = CHUNK(body, {\"strategy\": \"sentence\", \"max_chunk_size\": 5, \"sentence_overlap\": 5})",
            equalTo(
                "1:27: Validation Failed: 1: [chunking_settings] Invalid value [5.0]. "
                    + "[max_chunk_size] must be greater than or equal to [20.0];2: sentence_overlap[5] must be either 0 or 1;"
            )
        );
        fullText().error(
            "from test | EVAL chunks = CHUNK(body, {\"strategy\": \"sentence\", \"max_chunk_size\": 20, "
                + "\"sentence_overlap\": 1, \"extra_value\": \"foo\"})",
            equalTo("1:27: Validation Failed: 1: Sentence based chunking settings can not have the following settings: [extra_value];")
        );
    }

    public void testTopSnippetsFunctionInvalidInputs() {
        // Null field allowed
        defaultAnalyzer().query("from test | EVAL snippets = TOP_SNIPPETS(null, \"query\")");

        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(42, \"query\")",
            equalTo("1:29: first argument of [TOP_SNIPPETS(42, \"query\")] must be [string], found value [42] type [integer]")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, 42)",
            equalTo("1:29: second argument of [TOP_SNIPPETS(body, 42)] must be [string], found value [42] type [integer]")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", null)",
            equalTo("1:29: third argument of [TOP_SNIPPETS(body, \"query\", null)] cannot be null, received [null]")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", \"notamap\")",
            equalTo("1:29: third argument of [TOP_SNIPPETS(body, \"query\", \"notamap\")] must be a map expression, received [\"notamap\"]")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"invalid\": \"foobar\"})",
            startsWith("1:29: Invalid option [invalid] in [TOP_SNIPPETS(body, \"query\", {\"invalid\": \"foobar\"})]")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"num_words\": \"foobar\"})",
            equalTo(
                "1:29: Invalid option [num_words] in [TOP_SNIPPETS(body, \"query\", {\"num_words\": \"foobar\"})], "
                    + "cannot cast [foobar] to [integer]"
            )
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"num_snippets\": \"foobar\"})",
            equalTo(
                "1:29: Invalid option [num_snippets] in [TOP_SNIPPETS(body, \"query\", {\"num_snippets\": \"foobar\"})], "
                    + "cannot cast [foobar] to [integer]"
            )
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"num_snippets\": -1})",
            equalTo("1:29: 'num_snippets' option must be a positive integer, found [-1]")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"num_snippets\": 0})",
            equalTo("1:29: 'num_snippets' option must be a positive integer, found [0]")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"num_words\": -1})",
            equalTo("1:29: 'num_words' option must be a non-negative integer, found [-1]")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"encoder\": \"xml\"})",
            equalTo("1:29: 'encoder' option must be 'default' or 'html', found [xml]")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"pre_tag\": \"<b>\"})",
            equalTo("1:29: 'pre_tag', 'post_tag', and 'encoder' options require 'highlight' to be true")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"post_tag\": \"</b>\"})",
            equalTo("1:29: 'pre_tag', 'post_tag', and 'encoder' options require 'highlight' to be true")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"highlight\": false, \"encoder\": \"html\"})",
            equalTo("1:29: 'pre_tag', 'post_tag', and 'encoder' options require 'highlight' to be true")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"highlight\": 123})",
            equalTo(
                "1:29: Invalid option [highlight] in [TOP_SNIPPETS(body, \"query\", {\"highlight\": 123})], "
                    + "cannot cast [123] to [boolean]"
            )
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"num_snippets\": true})",
            equalTo(
                "1:29: Invalid option [num_snippets] in [TOP_SNIPPETS(body, \"query\", {\"num_snippets\": true})], "
                    + "cannot cast [true] to [integer]"
            )
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"num_words\": true})",
            equalTo(
                "1:29: Invalid option [num_words] in [TOP_SNIPPETS(body, \"query\", {\"num_words\": true})], "
                    + "cannot cast [true] to [integer]"
            )
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"order\": \"invalid\"})",
            equalTo("1:29: 'order' option must be 'score' or 'none', found [invalid]")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"analyzer\": \"\"})",
            equalTo("1:29: 'analyzer' option must be a non-empty string")
        );
        fullText().error(
            "from test | EVAL snippets = TOP_SNIPPETS(body, \"query\", {\"analyzer\": \"  \"})",
            equalTo("1:29: 'analyzer' option must be a non-empty string")
        );
    }

    public void testTimeSeriesWithUnsupportedDataType() {
        assumeTrue("requires metrics command", EsqlCapabilities.Cap.METRICS_GROUP_BY_ALL_WITH_TS_DIMENSIONS.isEnabled());

        // GroupByAll
        k8s().error(
            "TS k8s | STATS rate(network.eth0.tx)",
            equalTo(
                "1:16: first argument of [rate(network.eth0.tx)] must be [counter_long, counter_integer or counter_double], "
                    + "found value [network.eth0.tx] type [integer]"
            )
        );

        k8s().error(
            "TS k8s | STATS rate(network.eth0.tx) by tbucket(1m)",
            equalTo(
                "1:16: first argument of [rate(network.eth0.tx)] must be [counter_long, counter_integer or counter_double], "
                    + "found value [network.eth0.tx] type [integer]"
            )
        );

        k8s().error(
            "TS k8s | STATS avg(rate(network.eth0.tx))",
            equalTo(
                "1:20: first argument of [rate(network.eth0.tx)] must be [counter_long, counter_integer or counter_double], "
                    + "found value [network.eth0.tx] type [integer]"
            )
        );
    }

    public void testMvIntersectionValidatesDataTypesAreEqual() {
        List<Tuple<String, String>> values = List.of(
            new Tuple<>("[\"one\", \"two\", \"three\", \"four\", \"five\"]", "keyword"),
            new Tuple<>("[1, 2, 3, 4, 5]", "integer"),
            new Tuple<>("[1, 2, 3, 4, 5]::long", "long"),
            new Tuple<>("[1.1, 2.2, 3.3, 4.4, 5.5]", "double"),
            new Tuple<>("[false, true, true, false]", "boolean")
        );
        for (int i = 0; i < values.size(); i++) {
            for (int j = 0; j < values.size(); j++) {
                if (i == j) {
                    continue;
                }

                String query = "ROW a = "
                    + values.get(i).v1()
                    + ", b = "
                    + values.get(j).v1()
                    + " | EVAL finalValue = MV_INTERSECTION(a, b)";
                String expected = "second argument of [MV_INTERSECTION(a, b)] must be ["
                    + values.get(i).v2()
                    + "], found value [b] type ["
                    + values.get(j).v2()
                    + "]";
                tsdb().error(query, containsString(expected));
            }
        }
    }

    public void testMvUnionValidatesDataTypesAreEqual() {
        List<Tuple<String, String>> values = List.of(
            new Tuple<>("[\"one\", \"two\", \"three\", \"four\", \"five\"]", "keyword"),
            new Tuple<>("[1, 2, 3, 4, 5]", "integer"),
            new Tuple<>("[1, 2, 3, 4, 5]::long", "long"),
            new Tuple<>("[1.1, 2.2, 3.3, 4.4, 5.5]", "double"),
            new Tuple<>("[false, true, true, false]", "boolean")
        );

        for (int i = 0; i < values.size(); i++) {
            for (int j = 0; j < values.size(); j++) {
                if (i == j) {
                    continue;
                }
                String query = "ROW a = " + values.get(i).v1() + ", b = " + values.get(j).v1() + " | EVAL finalValue = MV_UNION(a, b)";
                String expected = "second argument of [MV_UNION(a, b)] must be ["
                    + values.get(i).v2()
                    + "], found value [b] type ["
                    + values.get(j).v2()
                    + "]";
                tsdb().error(query, containsString(expected));
            }
        }
    }

    /** METRICS_INFO and TS_INFO return a row per metric or time series: there is no document to run a Lucene query against. */
    public void testFullTextInStatsFilterAfterMetricsInfo() {
        for (String command : List.of("METRICS_INFO", "TS_INFO")) {
            for (String function : List.of("QSTR", "KQL")) {
                k8s().error(
                    "TS k8s | " + command + " | STATS c = COUNT(*) WHERE " + function + "(\"metric_name: network\"), d = COUNT(*)",
                    containsString("[" + function + "] function cannot be used after " + command)
                );
            }
        }
    }

    public void testMetricsInfoRequiresTsSource() {
        defaultAnalyzer().error("FROM test | METRICS_INFO", containsString("METRICS_INFO can only be used with TS source command"));
    }

    public void testMetricsInfoWithTsSource() {
        k8s().query("TS k8s | METRICS_INFO");
    }

    public void testMetricsInfoCannotBeUsedAfterStats() {
        k8s().error("TS k8s | STATS c = count(1) | METRICS_INFO", containsString("METRICS_INFO cannot be used after STATS command"));
    }

    public void testMetricsInfoCannotBeUsedAfterLimit() {
        k8s().error("TS k8s | LIMIT 10 | METRICS_INFO", containsString("METRICS_INFO cannot be used after LIMIT command"));
    }

    public void testMetricsInfoCannotBeUsedAfterSort() {
        k8s().error("TS k8s | SORT @timestamp | METRICS_INFO", containsString("METRICS_INFO cannot be used after SORT command"));
    }

    public void testTsInfoRequiresTsSource() {
        defaultAnalyzer().error("FROM test | TS_INFO", containsString("TS_INFO can only be used with TS source command"));
    }

    public void testTsInfoWithTsSource() {
        k8s().query("TS k8s | TS_INFO");
    }

    public void testTsInfoCannotBeUsedAfterStats() {
        k8s().error("TS k8s | STATS c = count(1) | TS_INFO", containsString("TS_INFO cannot be used after STATS command"));
    }

    public void testTsInfoCannotBeUsedAfterLimit() {
        k8s().error("TS k8s | LIMIT 10 | TS_INFO", containsString("TS_INFO cannot be used after LIMIT command"));
    }

    public void testTsInfoCannotBeUsedAfterSort() {
        k8s().error("TS k8s | SORT @timestamp | TS_INFO", containsString("TS_INFO cannot be used after SORT command"));
    }

    public void testDedupAcceptsGroupableColumnLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().query("FROM test* | KEEP name | LIMIT 1 BY name");
        dedupUnionTypesAnalyzer().query("FROM test* | KEEP name | DEDUP");
    }

    public void testDedupRejectsAggregateMetricDoubleLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(k8sDownsampled(), "FROM k8s | KEEP network.eth0.tx", "network.eth0.tx");
    }

    public void testDedupRejectsAggregateMetricDoubleWhenInSchema() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        k8sDownsampled().error(
            "FROM k8s | DEDUP",
            containsString(
                "cannot group by on [aggregate_metric_double] type for grouping [network.eth0.rx]; use a groupable type or drop it"
            )
        );
    }

    public void testDedupRejectsUnionTypeColumnLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(dedupUnionTypesAnalyzer(), "FROM test* | KEEP multi_typed", "multi_typed");
    }

    public void testDedupReportsRejectedKeysAtDedup() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().error(
            "FROM test* | KEEP multi_typed | DEDUP",
            equalTo(
                "1:33: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [integer] in [test1], [long] in [test2]"
            )
        );
        k8sDownsampled().error(
            "FROM k8s | KEEP network.eth0.tx | DEDUP",
            equalTo(
                "1:35: cannot group by on [aggregate_metric_double] type for grouping [network.eth0.tx];"
                    + " use a groupable type or drop it"
            )
        );
    }

    public void testDedupRejectsEveryUnionTypeColumnInScope() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().error(
            "FROM test* | DEDUP",
            allOf(
                containsString(
                    "Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                        + " [integer] in [test1], [long] in [test2]"
                ),
                containsString(
                    "Cannot use field [other_multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                        + " [ip] in [test1], [keyword] in [test2]"
                ),
                not(containsString("[unsupported]"))
            )
        );
    }

    public void testDedupRejectsUnionTypeColumnConvertedAfterDedup() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().error(
            "FROM test* | KEEP multi_typed | DEDUP | EVAL x = multi_typed::long",
            containsString("Cannot use field [multi_typed] due to ambiguities")
        );
    }

    public void testDedupRejectsUnionTypeColumnFromSubqueriesLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            analyzer().addEmployees().addIndex("employees_incompatible", "mapping-default-incompatible.json").stripErrorPrefix(true),
            "FROM (FROM employees | KEEP emp_no), (FROM employees_incompatible | KEEP emp_no)",
            "emp_no"
        );
    }

    public void testDedupIgnoresColumnOfUnsupportedTypesInEverySubquery() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        unsupportedInEverySubqueryAnalyzer().query("FROM (FROM ranges | KEEP x, name), (FROM other_ranges | KEEP x, name) | DEDUP");
    }

    public void testDedupAcceptsUnionTypeColumnConvertedOrDropped() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().query("FROM test* | EVAL multi_typed = multi_typed::long | DROP other_multi_typed | DEDUP");
    }

    public void testDedupIgnoresUnsupportedColumn() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().query("FROM test* | KEEP unsupported, name | DEDUP");
    }

    public void testDedupRejectsTimeSeriesRoleConflictLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(unsupportedInEverySubqueryAnalyzer(), "FROM role_conflict | KEEP x", "x");
    }

    public void testDedupRejectsColumnOfUnsupportedAndNullSubqueriesLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        TestAnalyzer analyzer = unsupportedInEverySubqueryAnalyzer();
        assertDedupRejectsLikeLimitBy(
            analyzer,
            "FROM (FROM ranges | KEEP x, name), (FROM other_ranges | EVAL x = null | KEEP x, name)",
            "x"
        );
        assertDedupRejectsLikeLimitBy(
            analyzer,
            "FROM (FROM other_ranges | EVAL x = null | KEEP x, name), (FROM ranges | KEEP x, name)",
            "x"
        );
    }

    public void testDedupRejectsColumnOfUnsupportedAndTypedNullSubqueriesLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        TestAnalyzer analyzer = unsupportedInEverySubqueryAnalyzer();
        assertDedupRejectsLikeLimitBy(
            analyzer,
            "FROM (FROM ranges | KEEP x, name), (FROM other_ranges | EVAL x = null::long | KEEP x, name)",
            "x"
        );
        assertDedupRejectsLikeLimitBy(
            analyzer,
            "FROM (FROM other_ranges | EVAL x = null::long | KEEP x, name), (FROM ranges | KEEP x, name)",
            "x"
        );
    }

    public void testColumnOfUnsupportedAndNullSubqueriesRejectedWhenUsed() {
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        String subqueries = "FROM (FROM ranges | KEEP x, name), (FROM other_ranges | EVAL x = null | KEEP x, name)";
        for (String use : List.of(" | EVAL y = x", " | WHERE x IS NULL", " | STATS c = COUNT(*) BY x")) {
            unsupportedInEverySubqueryAnalyzer().error(
                subqueries + use,
                containsString("Column [x] has conflicting data types in subqueries: [unsupported, null]")
            );
        }
    }

    public void testDedupIgnoresUnsupportedColumnMissingFromAnotherSubquery() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        unsupportedInEverySubqueryAnalyzer().query("FROM (FROM ranges | KEEP x, name), (FROM ints_longs | KEEP name) | DEDUP");
    }

    public void testDedupIgnoresUnsupportedColumnMissingFromAnotherSubqueryWithUnmappedFieldsLoadAll() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assumeTrue("requires LOAD_ALL", EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled());
        unsupportedInEverySubqueryAnalyzer().statement("SET unmapped_fields=\"load_all\"; FROM (FROM ranges), (ROW name = \"a\") | DEDUP");
        unsupportedInEverySubqueryAnalyzer().statement(
            "SET unmapped_fields=\"load_all\"; FROM (FROM ranges | KEEP x, name), (FROM ints_longs | KEEP name) | DEDUP"
        );
    }

    public void testDedupRejectsTimeSeriesRoleConflictMergedWithNullSubqueryLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            unsupportedInEverySubqueryAnalyzer(),
            "FROM (FROM role_conflict | KEEP x, name), (FROM other_ranges | EVAL x = null | KEEP x, name)",
            "x"
        );
    }

    public void testDedupRejectsNullSubqueryMergedWithTimeSeriesRoleConflictLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            unsupportedInEverySubqueryAnalyzer(),
            "FROM (FROM other_ranges | EVAL x = null | KEEP x, name), (FROM role_conflict | KEEP x, name)",
            "x"
        );
    }

    public void testDedupRejectsUnionTypeColumnMergedWithNullSubqueryLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            unsupportedInEverySubqueryAnalyzer(),
            "FROM (FROM ints_longs | KEEP x, name), (FROM other_ranges | EVAL x = null | KEEP x, name)",
            "x"
        );
    }

    public void testDedupRejectsNullSubqueryMergedWithUnionTypeColumnLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            unsupportedInEverySubqueryAnalyzer(),
            "FROM (FROM other_ranges | EVAL x = null | KEEP x, name), (FROM ints_longs | KEEP x, name)",
            "x"
        );
    }

    public void testDedupRejectsUnsupportedColumnMergedWithNestedRoleConflictLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            unsupportedInEverySubqueryAnalyzer(),
            "FROM (FROM ranges | KEEP x), (FROM (ROW x = null), (FROM role_conflict | KEEP x) | LIMIT 10)",
            "x"
        );
    }

    public void testDedupRejectsUnsupportedColumnMergedWithNestedRoleConflictWithUnmappedFieldsLoad() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsNestedRoleConflictWithUnmappedFields("load");
    }

    public void testDedupRejectsUnsupportedColumnMergedWithNestedRoleConflictWithUnmappedFieldsLoadAll() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assumeTrue("requires LOAD_ALL", EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled());
        assertDedupRejectsNestedRoleConflictWithUnmappedFields("load_all");
    }

    private void assertDedupRejectsNestedRoleConflictWithUnmappedFields(String unmappedFields) {
        String error = "Column [x] has conflicting data types in subqueries: [unsupported, null]";
        for (String projection : List.of("", " | KEEP x")) {
            String query = "SET unmapped_fields=\""
                + unmappedFields
                + "\"; "
                + "FROM (FROM ranges | KEEP x), (FROM (ROW x = null), (FROM role_conflict | KEEP x) | LIMIT 10"
                + projection
                + ")";
            unsupportedInEverySubqueryAnalyzer().statementError(query + " | LIMIT 1 BY x", containsString(error));
            unsupportedInEverySubqueryAnalyzer().statementError(query + " | DEDUP", containsString(error));
        }
    }

    public void testDedupRejectsNestedRoleConflictMergedWithUnsupportedColumnLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            unsupportedInEverySubqueryAnalyzer(),
            "FROM (FROM (ROW x = null), (FROM role_conflict | KEEP x) | LIMIT 10), (FROM ranges | KEEP x)",
            "x"
        );
    }

    public void testDedupRejectsUnsupportedColumnMergedWithProjectedNestedRoleConflictLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            unsupportedInEverySubqueryAnalyzer(),
            "FROM (FROM ranges | KEEP x), (FROM (ROW x = null), (FROM role_conflict | KEEP x) | LIMIT 10 | KEEP x)",
            "x"
        );
    }

    public void testDedupRejectsProjectedNestedRoleConflictMergedWithUnsupportedColumnLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            unsupportedInEverySubqueryAnalyzer(),
            "FROM (FROM (ROW x = null), (FROM role_conflict | KEEP x) | LIMIT 10 | KEEP x), (FROM ranges | KEEP x)",
            "x"
        );
    }

    public void testDedupRejectsUnionTypeColumnBeforeUnsupportedSubqueryLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(unsupportedInEverySubqueryAnalyzer(), "FROM (FROM ints_longs | KEEP x), (FROM ranges | KEEP x)", "x");
    }

    public void testDedupRejectsUnionTypeColumnAfterUnsupportedSubqueryLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(unsupportedInEverySubqueryAnalyzer(), "FROM (FROM ranges | KEEP x), (FROM ints_longs | KEEP x)", "x");
    }

    public void testDedupRejectsSubqueryConflictForkedAfterLookupOfUnsupportedTypeLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            unsupportedInEverySubqueryAnalyzer(),
            "FROM (FROM ints | KEEP x, name), (FROM kws | KEEP x, name)"
                + " | FORK (LOOKUP JOIN lookup_ranges ON name | KEEP x, name) (WHERE name == \"a\")",
            "x"
        );
    }

    public void testDedupRejectsSubqueryConflictForkedBeforeLookupOfUnsupportedTypeLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            unsupportedInEverySubqueryAnalyzer(),
            "FROM (FROM ints | KEEP x, name), (FROM kws | KEEP x, name)"
                + " | FORK (WHERE name == \"a\") (LOOKUP JOIN lookup_ranges ON name | KEEP x, name)",
            "x"
        );
    }

    public void testDedupIgnoresColumnEqlCannotExtract() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        Map<String, EsField> mapping = Map.of(
            "name",
            new EsField("name", KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "ts_nanos",
            new EsField("ts_nanos", DataType.DATE_NANOS, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        analyzer().addIndex("eql_unconv", IndexResolution.valid(EsIndexGenerator.esIndex("eql_unconv", mapping)))
            .query("EQL eql_unconv \"process where true\" | DEDUP");
    }

    public void testDedupRejectsUnionTypeColumnFromThreeSubqueriesLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires subqueries in FROM", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            analyzer().addEmployees().addIndex("employees_incompatible", "mapping-default-incompatible.json").stripErrorPrefix(true),
            "FROM (FROM employees | KEEP emp_no), (FROM employees | KEEP emp_no), (FROM employees_incompatible | KEEP emp_no)",
            "emp_no"
        );
    }

    public void testDedupRejectsUnionTypeColumnKeptBeforeForkLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            dedupUnionTypesAnalyzer(),
            "FROM test* | KEEP multi_typed, name | FORK (WHERE true) (WHERE true)",
            "multi_typed"
        );
    }

    public void testDedupRejectsUnionTypeColumnKeptAfterForkLikeLimitBy() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assertDedupRejectsLikeLimitBy(
            dedupUnionTypesAnalyzer(),
            "FROM test* | FORK (WHERE true) (WHERE true) | KEEP multi_typed",
            "multi_typed"
        );
    }

    public void testDedupRejectsUnionTypeColumnInForkBranch() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().error(
            "FROM test* | KEEP multi_typed, name | FORK (DEDUP) (WHERE true)",
            containsString("Cannot use field [multi_typed] due to ambiguities")
        );
    }

    public void testDedupRejectsUnionTypeColumnWithUnmappedFieldsLoad() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().statementError(
            "SET unmapped_fields=\"load\"; FROM test* | KEEP multi_typed | DEDUP",
            containsString("Cannot use field [multi_typed] due to ambiguities")
        );
    }

    public void testDedupRejectsUnionTypeColumnWithUnmappedFieldsNullify() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().statementError(
            "SET unmapped_fields=\"nullify\"; FROM test* | KEEP multi_typed | DEDUP",
            containsString("Cannot use field [multi_typed] due to ambiguities")
        );
    }

    public void testDedupIgnoresUnsupportedColumnKeptBeforeFork() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().query("FROM test* | KEEP unsupported, name | FORK (WHERE true) (WHERE true) | DEDUP");
    }

    public void testDedupIgnoresUnsupportedColumnKeptAfterFork() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().query("FROM test* | FORK (WHERE true) (WHERE true) | KEEP unsupported, name | DEDUP");
    }

    public void testDedupIgnoresUnsupportedColumnInForkBranch() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().query("FROM test* | KEEP unsupported, name | FORK (DEDUP) (WHERE true)");
    }

    public void testDedupIgnoresUnsupportedColumnWithUnmappedFieldsLoad() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().statement("SET unmapped_fields=\"load\"; FROM test* | KEEP unsupported, name | DEDUP");
    }

    public void testDedupIgnoresUnsupportedColumnWithUnmappedFieldsNullify() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().statement("SET unmapped_fields=\"nullify\"; FROM test* | KEEP unsupported, name | DEDUP");
    }

    public void testRenamingUnsupportedColumnBeforeDedupFailsAtRename() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().error(
            "FROM test* | RENAME unsupported AS u | KEEP u, name | DEDUP",
            equalTo("1:21: Cannot use field [unsupported] with unsupported type [ip_range]")
        );
    }

    public void testRenamingUnionTypeColumnBeforeDedupFailsAtRename() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        dedupUnionTypesAnalyzer().error(
            "FROM test* | RENAME multi_typed AS m | KEEP m | DEDUP",
            equalTo(
                "1:21: Cannot use field [multi_typed] due to ambiguities being mapped as [2] incompatible types:"
                    + " [integer] in [test1], [long] in [test2]"
            )
        );
    }

    /**
     * DEDUP's keys go through the same checks as {@code LIMIT 1 BY} keys, so it rejects {@code column} with the error
     * {@code LIMIT 1 BY column} gives. An error on the key is reported at the position of {@code DEDUP}; one raised inside a
     * subquery is reported there for both commands.
     */
    private static void assertDedupRejectsLikeLimitBy(TestAnalyzer analyzer, String query, String column) {
        String limitBy = analyzer.error(query + " | LIMIT 1 BY " + column, containsString("[" + column + "]"));
        String onDedup = "1:" + ((query + " | ").length() + 1) + limitBy.substring(limitBy.indexOf(": "));
        analyzer.error(query + " | DEDUP", anyOf(equalTo(onDedup), equalTo(limitBy)));
    }

    /**
     * An index pattern with two union-type columns, a column of an unsupported type and a regular one.
     */
    private TestAnalyzer dedupUnionTypesAnalyzer() {
        Map<String, EsField> mapping = Map.of(
            "multi_typed",
            new InvalidMappedField("multi_typed", new TreeMap<>(Map.of("integer", Set.of("test1"), "long", Set.of("test2")))),
            "other_multi_typed",
            new InvalidMappedField("other_multi_typed", new TreeMap<>(Map.of("ip", Set.of("test1"), "keyword", Set.of("test2")))),
            "unsupported",
            new UnsupportedEsField("unsupported", List.of("ip_range")),
            "name",
            new EsField("name", KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        return analyzer().addIndex("test*", IndexResolution.valid(EsIndexGenerator.esIndex("test*", mapping))).stripErrorPrefix(true);
    }

    /**
     * Indices where {@code x} is unsupported in every one: a plain unsupported type in {@code ranges} and {@code other_ranges},
     * a union of {@code integer} and {@code long} in {@code ints_longs}, and a time-series role conflict in {@code role_conflict}.
     */
    private TestAnalyzer unsupportedInEverySubqueryAnalyzer() {
        EsField name = new EsField("name", KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        Map<String, EsField> ranges = Map.of("x", new UnsupportedEsField("x", List.of("ip_range")), "name", name);
        Map<String, EsField> otherRanges = Map.of("x", new UnsupportedEsField("x", List.of("integer_range")), "name", name);
        Map<String, EsField> intsLongs = Map.of(
            "x",
            new InvalidMappedField("x", new TreeMap<>(Map.of("integer", Set.of("ints"), "long", Set.of("longs")))),
            "name",
            name
        );
        Map<String, EsField> roleConflict = Map.of(
            "x",
            new InvalidMappedTsField("x", "Cannot use field [x], it is a dimension in [test1] and a metric in [test2]"),
            "name",
            name
        );
        return analyzer().addIndex("ranges", IndexResolution.valid(EsIndexGenerator.esIndex("ranges", ranges)))
            .addIndex("other_ranges", IndexResolution.valid(EsIndexGenerator.esIndex("other_ranges", otherRanges)))
            .addIndex("ints_longs", IndexResolution.valid(EsIndexGenerator.esIndex("ints_longs", intsLongs)))
            .addIndex("role_conflict", IndexResolution.valid(EsIndexGenerator.esIndex("role_conflict", roleConflict)))
            .addIndex(
                "ints",
                IndexResolution.valid(
                    EsIndexGenerator.esIndex(
                        "ints",
                        Map.of("x", new EsField("x", INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE), "name", name)
                    )
                )
            )
            .addIndex(
                "kws",
                IndexResolution.valid(
                    EsIndexGenerator.esIndex(
                        "kws",
                        Map.of("x", new EsField("x", KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE), "name", name)
                    )
                )
            )
            .addLookupIndex(
                "lookup_ranges",
                IndexResolution.valid(EsIndexGenerator.esIndex("lookup_ranges", ranges, Map.of("lookup_ranges", IndexMode.LOOKUP)))
            )
            .stripErrorPrefix(true);
    }

    private void checkVectorFunctionsNullArgs(String functionInvocation) throws Exception {
        fullText().query("from test | eval similarity = " + functionInvocation);
    }

    public void testUnsupportedMetadata() {
        k8s().error(
            "FROM k8s METADATA unknown_field",
            equalTo("1:1: unresolved metadata fields: [?unknown_field]\nline 1:19: Unresolved metadata pattern [unknown_field]")
        );
    }

    public void testMMRDiversifyFieldIsValid() {
        defaultAnalyzer().query("row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr on dense_embedding limit 10");

        defaultAnalyzer().error(
            "row dense_embedding=\"hello\" | mmr on dense_embedding limit 10",
            equalTo("1:31: MMR diversify field must be a dense vector field")
        );
    }

    public void testMMRLimitIsValid() {
        defaultAnalyzer().query("row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr on dense_embedding limit 10");
        defaultAnalyzer().error(
            "row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr on dense_embedding limit -5",
            equalTo("1:58: MMR limit must be a positive integer, got [-5]")
        );

        defaultAnalyzer().error(
            "row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr on dense_embedding limit 0",
            equalTo("1:58: MMR limit must be a positive integer, got [0]")
        );
    }

    public void testMMRResolvedQueryVectorIsValid() {
        defaultAnalyzer().query(
            "row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr [0.5, 0.4, 0.3, 0.2]::dense_vector on dense_embedding limit 10"
        );

        defaultAnalyzer().query(
            "row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr [0.5, 0.4, 0.3, 0.2] on dense_embedding limit 10"
        );
        defaultAnalyzer().addAnalysisTestsInferenceResolution().query(Strings.format("""
            row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector
            | mmr TEXT_EMBEDDING("some text", "%s") on dense_embedding limit 10
            """, TEXT_EMBEDDING_INFERENCE_ID));

        defaultAnalyzer().query("row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr \"7e7e\" on dense_embedding limit 10");
        defaultAnalyzer().query("row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr [15, 16, 20] on dense_embedding limit 10");

        fullText().error(
            "FROM test | LIMIT 100 | MMR published_date ON vector LIMIT 10",
            equalTo("1:25: MMR query vector must be a DENSE_VECTOR, found [published_date] of type [DATETIME]")
        );
    }

    public void testMMRUnresolvedQueryVector() {
        defaultAnalyzer().error(
            "row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr _score on dense_embedding limit 10",
            containsString("Unknown column [_score]")
        );
    }

    public void testMMRLambdaValueIsValid() {
        defaultAnalyzer().query(
            "row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr on dense_embedding limit 10 with { \"lambda\": 0.5 }"
        );

        defaultAnalyzer().error(
            "row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr on dense_embedding limit 10 with { \"unknown\": true }",
            equalTo("1:58: Invalid option [unknown] in [mmr on dense_embedding limit 10 with { \"unknown\": true }]")
        );

        defaultAnalyzer().error(
            "row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr on dense_embedding limit 10 with "
                + "{ \"lambda\": 0.5, \"unknown_extra\": true }",
            containsString("1:58: Invalid option [unknown_extra]")
        );

        defaultAnalyzer().error(
            "row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr on dense_embedding limit 10 with { \"lambda\": 2.5 }",
            equalTo("1:58: MMR lambda value must be a number between 0.0 and 1.0, got [2.5]")
        );
        defaultAnalyzer().error(
            "row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector | mmr on dense_embedding limit 10 with { \"lambda\": -2.5 }",
            equalTo("1:58: MMR lambda value must be a number between 0.0 and 1.0, got [-2.5]")
        );

        defaultAnalyzer().error("""
            row dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector
            | mmr on dense_embedding limit 10 with { "lambda": "hello" }
            """, equalTo("2:3: expected lambda to be numeric, got [\"hello\"]"));
    }

    public void testMMRLimitedInput() {
        defaultAnalyzer().error("""
            FROM test
            | EVAL dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector
            | MMR ON dense_embedding LIMIT 10
            """, containsString("MMR can only be used on a limited number of rows. Consider adding a LIMIT before MMR."));

        defaultAnalyzer().error("""
            FROM (FROM test METADATA _index, _id, _score | EVAL dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector),
                 (FROM test METADATA _index, _id, _score | LIMIT 10)
            | MMR ON dense_embedding LIMIT 10
            """, containsString("MMR can only be used on a limited number of rows. Consider adding a LIMIT before MMR."));
    }

    /**
     * The rows come from the left side of an IN subquery: a {@code LIMIT} in the subquery limits only the subquery.
     */
    public void testMMRLimitedInputWithInSubquery() {
        defaultAnalyzer().error("""
            FROM test
            | WHERE emp_no IN (FROM test | LIMIT 10 | KEEP emp_no)
            | EVAL dense_embedding=[0.5, 0.4, 0.3, 0.2]::dense_vector
            | MMR ON dense_embedding LIMIT 10
            """, containsString("MMR can only be used on a limited number of rows. Consider adding a LIMIT before MMR."));
    }

    public void testTopSnippetsQueryFoldableAfterOptimization() {
        defaultAnalyzer().query("FROM test | EVAL x = TOP_SNIPPETS(first_name, \"search terms\")");
    }

    public void testTopSnippetsQueryFoldableConcatConstants() {
        defaultAnalyzer().query("FROM test | EVAL x = TOP_SNIPPETS(first_name, CONCAT(\"search\", \" terms\"))");
    }

    public void testBareHighlightRequiresQuery() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT",
            containsString("HIGHLIGHT requires a query or a preceding full-text WHERE")
        );
    }

    public void testHighlightOnStarRequiresHighlightableFields() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(defaultAnalyzer()).error(
            "ROW i = 1 | HIGHLIGHT \"x\" ON *",
            allOf(
                containsString("HIGHLIGHT found no text or keyword fields to highlight; add an explicit ON clause"),
                not(containsString("Invalid query"))
            )
        );
    }

    public void testBarePureNegativeHighlightRequiresExplicitOn() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(fullText()).error(
            "FROM test | HIGHLIGHT NOT MATCH(title, \"x\")",
            containsString("HIGHLIGHT found no text or keyword fields to highlight; add an explicit ON clause")
        );
    }

    public void testDerivedOnRejectsNonHighlightableQueryField() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(fullText()).error(
            "FROM test | HIGHLIGHT MATCH(title, \"fox\") AND MATCH(id, 1)",
            allOf(
                containsString("id"),
                containsString("text or keyword"),
                not(containsString("found no text or keyword fields to highlight"))
            )
        );
        supportsHighlightImplicit(fullText()).query("FROM test | WHERE MATCH(title, \"fox\") AND MATCH(id, 1) | HIGHLIGHT");
    }

    public void testNotUnsupportedQueryReportsStructuralErrorNotEmptyOn() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(fullText()).error(
            "FROM test | HIGHLIGHT NOT (LENGTH(title) > 3)",
            allOf(
                containsString("HIGHLIGHT query must be a full-text function"),
                not(containsString("found no text or keyword fields to highlight"))
            )
        );
    }

    public void testQstrQualifierWithDefaultFieldAcceptedWithoutOn() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(fullText()).query("FROM test | HIGHLIGHT QSTR(\"body:fox\", {\"default_field\": \"title\"})");
    }

    public void testNotKqlFallsBackWithoutExplicitOn() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(fullText()).query("FROM test | HIGHLIGHT NOT KQL(\"foo\")");
    }

    public void testMatchAndNotQstrAcceptedWithoutOn() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(fullText()).query("FROM test | HIGHLIGHT MATCH(title, \"fox\") AND NOT QSTR(\"body:bar\")");
    }

    public void testHighlightImplicitQueryMustTargetOnField() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(fullText()).error(
            "FROM test | WHERE MATCH(title, \"x\") | HIGHLIGHT ON body",
            allOf(containsString("derived its query from a preceding WHERE"), containsString("title"), containsString("body"))
        );
        supportsHighlightImplicit(fullText()).query(
            "FROM test | WHERE QSTR(\"fox\", {\"default_field\": \"body\"}) AND MATCH(title, \"fox\") | HIGHLIGHT ON title"
        );
        supportsHighlightImplicit(fullText()).query(
            "FROM test | WHERE QSTR(\"fox\", {\"fields\": [\"body\"]}) AND MATCH(title, \"fox\") | HIGHLIGHT ON title"
        );
    }

    /** Query analyzer and values analyzer may differ, exactly like {@code WHERE MATCH}. WITH sets only the values side. */
    public void testHighlightQueryAndValuesAnalyzersMayDiffer() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(fullText()).query("FROM test | WHERE MATCH(title, \"fox\", {\"analyzer\": \"whitespace\"}) | HIGHLIGHT");
        supportsHighlightImplicit(fullText()).query(
            "FROM test | WHERE MATCH(title, \"fox\", {\"analyzer\": \"whitespace\"}) | HIGHLIGHT WITH { \"analyzer\": \"whitespace\" }"
        );
    }

    /** A mapping analyzer no longer has to match the borrowed query analyzer, and different ON fields may use different analyzers. */
    public void testHighlightMappingAnalyzerAllowsAnyQueryAnalyzer() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        TestAnalyzer booksEnglish = supportsHighlightImplicit(
            analyzer().addIndex("books_english", "mapping-books_english.json").stripErrorPrefix(true)
        );
        booksEnglish.query("FROM books_english | WHERE MATCH(title, \"ring\") | HIGHLIGHT ON title");
        booksEnglish.query("FROM books_english | WHERE MATCH(title, \"ring\", {\"analyzer\": \"whitespace\"}) | HIGHLIGHT ON title");
        booksEnglish.query("FROM books_english | HIGHLIGHT \"ring\" ON title, publisher");
        assertWarnings(englishFallbackWarning("title"));
    }

    public void testHighlightImplicitDerivedQueryFailureIsFramedAsDerived() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(fullText()).error(
            "FROM test | WHERE KQL(\"title: (fox\") | HIGHLIGHT ON title",
            allOf(containsString("Invalid query derived from WHERE for HIGHLIGHT:"), not(containsString("Invalid query [")))
        );
    }

    public void testHighlightImplicitRejectedOnOlderTransportVersion() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        defaultAnalyzer().minimumTransportVersion(Highlight.ESQL_HIGHLIGHT)
            .error(
                "FROM test | HIGHLIGHT \"search\"",
                containsString("HIGHLIGHT with a derived query or field list is not supported on every participating node")
            );
        fullText().minimumTransportVersion(Highlight.ESQL_HIGHLIGHT)
            .error(
                "FROM test | WHERE MATCH(title, \"fox\") | HIGHLIGHT ON title",
                containsString("HIGHLIGHT with a derived query or field list is not supported on every participating node")
            );
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT \"fox\" ON title");
    }

    public void testHighlightRejectsInvalidOptionEnums() {
        assertInvalidHighlightOption("encoder", "xml");
        assertInvalidHighlightOption("boundary_scanner", "chars");
        assertInvalidHighlightOption("order", "doc");
        // boundary_scanner and order are case-insensitive, but encoder mirrors Query DSL and is case-sensitive.
        assertInvalidHighlightOption("encoder", "HTML");
    }

    public void testHighlightRejectsInvalidOptionValues() {
        assertInvalidHighlightOptionValue("analyzer", "123", containsString("Option [analyzer] must be a string"));
        assertInvalidHighlightOptionValue("pre_tags", "123", containsString("Option [pre_tags] must be a string"));
        assertInvalidHighlightOptionValue("post_tags", "true", containsString("Option [post_tags] must be a string"));
        assertInvalidHighlightOptionValue(
            "pre_tags",
            "\"" + "x".repeat(257) + "\"",
            containsString("Option [pre_tags] must be at most [256] characters, found [257]")
        );
        assertInvalidHighlightOptionValue(
            "boundary_scanner_locale",
            "123",
            containsString("Option [boundary_scanner_locale] must be a string")
        );
        assertInvalidHighlightOptionValue(
            "boundary_scanner_locale",
            "\"en_US\"",
            allOf(
                containsString("Option [boundary_scanner_locale] has invalid language tag"),
                containsString("[en_US] is not a valid language tag")
            )
        );
        assertInvalidHighlightOptionValue("number_of_fragments", "0.9", containsString("Option [number_of_fragments] must be an integer"));
        assertInvalidHighlightOptionValue("fragment_size", "10.5", containsString("Option [fragment_size] must be an integer"));
        assertInvalidHighlightOptionValue("max_analyzed_offset", "10.9", containsString("Option [max_analyzed_offset] must be an integer"));
        assertInvalidHighlightOptionValue("number_of_fragments", "-1", containsString("Option [number_of_fragments] must be >= 0"));
        assertInvalidHighlightOptionValue("fragment_size", "-1", containsString("Option [fragment_size] must be >= 0"));
        assertInvalidHighlightOptionValue("no_match_size", "-1", containsString("Option [no_match_size] must be >= 0"));
        assertInvalidHighlightOptionValue(
            "max_analyzed_offset",
            "0",
            containsString("Option [max_analyzed_offset] must be a positive integer, or -1")
        );
        assertInvalidHighlightOptionValue(
            "max_analyzed_offset",
            "-2",
            containsString("Option [max_analyzed_offset] must be a positive integer, or -1")
        );
    }

    public void testHighlightAcceptsValidQueries() {
        supportsHighlight(defaultAnalyzer()).query(
            "FROM test | HIGHLIGHT \"\\\"quick fox\\\" OR (ca* AND jump~) OR /f[ao]x/\" ON first_name"
        );
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT MATCH(title, \"fox\") ON title");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT MATCH_PHRASE(title, \"quick fox\") ON title");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT QSTR(\"title: fox\") ON title");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT title : \"fox\" ON title");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT MATCH(title, \"fox\") OR MATCH(body, \"bar\") ON title, body");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT MATCH(title, \"fox\") AND MATCH(body, \"bar\") ON title, body");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT NOT MATCH(title, \"fox\") ON title");
        supportsHighlight(fullText()).query("FROM test | SORT id | LIMIT 5 | HIGHLIGHT MATCH(title, \"fox\") ON title");
        supportsHighlight(fullText()).query("FROM test | WHERE MATCH(title, \"fox\") | HIGHLIGHT \"fox\" ON title");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT MATCH(title, \"fox\", {\"fuzzy_rewrite\": \"top_terms_10\"}) ON title");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT QSTR(\"fox\", {\"allow_leading_wildcard\": false}) ON title");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT KQL(\"title: fox\") ON title");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT KQL(\"title: fox\") OR MATCH(title, \"dog\") ON title");
        supportsHighlight(defaultAnalyzer()).query("FROM test | HIGHLIGHT \"search\" ON first_name WITH { \"analyzer\": \"standard\" }");
        supportsHighlight(fullText()).query(
            "FROM test | HIGHLIGHT MATCH(title, \"fox\", {\"analyzer\": \"whitespace\"}) ON title WITH { \"analyzer\": \"whitespace\" }"
        );
        supportsHighlight(fullText()).query(
            "FROM test | HIGHLIGHT MATCH_PHRASE(title, \"quick fox\", {\"analyzer\": \"whitespace\"}) ON title"
                + " WITH { \"analyzer\": \"whitespace\" }"
        );
        supportsHighlight(fullText()).query(
            "FROM test | EVAL t = to_text(concat(title, body), {\"analyzer\": \"whitespace\"})"
                + " | HIGHLIGHT MATCH(t, \"fox\", {\"analyzer\": \"whitespace\"}) ON t"
        );
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT MATCH(title, \"fox\", {\"analyzer\": \"standard\"}) ON title");
        supportsHighlight(fullText()).query(
            "FROM test | HIGHLIGHT MATCH(title, \"fox\", {\"analyzer\": \"standard\"}) ON title WITH { \"analyzer\": \"standard\" }"
        );
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT MATCH(title, \"fox\", {\"analyzer\": \"whitespace\"}) ON title");
        supportsHighlight(fullText()).query(
            "FROM test | HIGHLIGHT MATCH(title, \"fox\", {\"analyzer\": \"simple\"}) OR"
                + " MATCH(body, \"bar\", {\"analyzer\": \"whitespace\"}) ON title, body"
        );
        // Full-text functions inside a HIGHLIGHT query are used to define highlighting terms, not as Lucene filter predicates.
        // They must be allowed on non-STANDARD (e.g. time-series) indices.
        supportsHighlight(k8s()).query("TS k8s | HIGHLIGHT MATCH(event_log, \"fox\") ON event_log");
        supportsHighlight(k8s()).query("TS k8s | HIGHLIGHT event_log : \"fox\" ON event_log");
        supportsHighlight(k8s()).query("TS k8s | HIGHLIGHT (event_log : \"fox\") OR (event_log : \"dog\") ON event_log");
        supportsHighlight(k8s()).query(
            "TS k8s | LIMIT 100 | HIGHLIGHT MATCH(event_log, \"fox\") OR MATCH(event_log, \"dog\") ON event_log"
        );
    }

    public void testHighlightOnTimeSeriesWithWhereClause() {
        supportsHighlight(k8s()).query("TS k8s | WHERE MATCH(event_log, \"fox\") | HIGHLIGHT MATCH(event_log, \"fox\") ON event_log");
    }

    /**
     * Kibana turns a filter pill on a TS data view into {@code field : value}, so the match operator must accept
     * fields of a TS source, dimensions included.
     */
    public void testMatchOperatorAcceptedOnTimeSeriesField() {
        k8s().query("TS k8s | WHERE cluster : \"prod\"");
        k8s().query("TS k8s | WHERE event_log : \"fox\"");
        k8s().query("TS k8s | WHERE events_received : 5");
    }

    public void testMatchFunctionAcceptedOnTimeSeriesField() {
        k8s().query("TS k8s | WHERE MATCH(cluster, \"prod\")");
        k8s().query("TS k8s | WHERE MATCH(event_log, \"fox dog\", {\"operator\": \"AND\"})");
    }

    public void testMatchPhraseAcceptedOnTimeSeriesField() {
        k8s().query("TS k8s | WHERE MATCH_PHRASE(event_log, \"quick fox\")");
    }

    public void testKnnAcceptedOnTimeSeriesField() {
        fullTextTimeSeries().query("TS test | WHERE KNN(vector, [0, 1, 2])");
    }

    public void testFullTextFunctionRejectedOnLookupField() {
        analyzerWithLanguagesLookup().error(
            "FROM test | EVAL language_code = languages | LOOKUP JOIN languages_lookup ON language_code"
                + " | WHERE language_name : \"English\"",
            containsString(
                "[:] operator cannot operate on [language_name], supplied by an index [languages_lookup] in non-STANDARD mode [lookup]"
            )
        );
    }

    public void testHighlightAnalyzerOption() {
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"search\" ON first_name WITH { \"analyzer\": \"not_a_real_analyzer\" }",
            containsString("[not_a_real_analyzer] is not a registered analyzer")
        );
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"fox AND\" ON first_name WITH { \"analyzer\": \"whitespace\" }",
            containsString("Invalid query [fox AND] in HIGHLIGHT:")
        );
        // Unknown analyzer: skip the query error. Non-string analyzer: keep both.
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"fox AND\" ON first_name WITH { \"analyzer\": \"not_a_real_analyzer\" }",
            allOf(containsString("[not_a_real_analyzer] is not a registered analyzer"), not(containsString("Invalid query")))
        );
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"fox AND\" ON first_name WITH { \"analyzer\": 123 }",
            allOf(containsString("Option [analyzer] must be a string"), containsString("Invalid query [fox AND]"))
        );
    }

    /** A declared analyzer failure must preserve source locations and other verification errors. */
    public void testHighlightUnknownDeclaredAnalyzer() {
        analyzer().minimumTransportVersion(TransportVersion.current())
            .error(
                """
                    ROW t = TO_TEXT("fox", {"analyzer": "not_a_real_analyzer"})
                    | HIGHLIGHT "fox" ON t WITH {"number_of_fragments": -1}
                    | LIMIT 10
                    """,
                allOf(
                    containsString("line 1:9: [not_a_real_analyzer] is not a registered analyzer"),
                    containsString("Option [number_of_fragments] must be >= 0")
                )
            );
    }

    public void testHighlightWithAnalyzerDivergesFromBorrowedLeaf() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlightImplicit(fullText()).query(
            "FROM test | WHERE MATCH(title, \"fox\", {\"analyzer\": \"whitespace\"})"
                + " | HIGHLIGHT ON title WITH { \"analyzer\": \"keyword\" }"
        );
    }

    /** A resolvable WITH does not clear an unresolvable analyzer on the borrowed query. */
    public void testHighlightDerivedAnalyzerNotFoundGetsTargetedMessage() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        for (String query : List.of(
            "FROM test | WHERE MATCH(title, \"fox\", {\"analyzer\": \"my_custom_analyzer\"}) | HIGHLIGHT ON title",
            "FROM test | WHERE MATCH(title, \"fox\", {\"analyzer\": \"my_custom_analyzer\"}) AND MATCH(body, \"bar\") | HIGHLIGHT ON body",
            "FROM test | WHERE QSTR(\"title:\\\"return\\\"\", {\"analyzer\": \"standard\", \"quote_analyzer\": \"my_custom_analyzer\"})"
                + " | HIGHLIGHT ON title",
            "FROM test | WHERE MATCH(title, \"fox\", {\"analyzer\": \"my_custom_analyzer\"})"
                + " | HIGHLIGHT ON title WITH { \"analyzer\": \"whitespace\" }"
        )) {
            supportsHighlightImplicit(fullText()).error(
                query,
                allOf(
                    containsString("HIGHLIGHT derived its query from a preceding WHERE"),
                    containsString("refers to analyzer [my_custom_analyzer]"),
                    containsString("Write the query on HIGHLIGHT without that analyzer option"),
                    not(containsString("[my_custom_analyzer] is not a registered analyzer"))
                )
            );
        }
    }

    /** An unresolvable WITH analyzer reports the registry failure, even when the borrowed query names it too. */
    public void testHighlightWithAnalyzerFailureReportsRawRegistryError() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        for (String borrowed : List.of("whitespace", "my_custom_analyzer")) {
            supportsHighlightImplicit(fullText()).error(
                "FROM test | WHERE MATCH(title, \"fox\", {\"analyzer\": \""
                    + borrowed
                    + "\"})"
                    + " | HIGHLIGHT ON title WITH { \"analyzer\": \"my_custom_analyzer\" }",
                containsString("[my_custom_analyzer] is not a registered analyzer")
            );
        }
    }

    public void testHighlightReportsUnregisteredLeafAnalyzerEvenWhenWithOverridesIt() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT MATCH(title, \"fox\", {\"analyzer\": \"not_a_real_analyzer\"}) ON title"
                + " WITH { \"analyzer\": \"whitespace\" }",
            containsString("[not_a_real_analyzer] is not a registered analyzer")
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT QSTR(\"title:\\\"fox\\\"\", {\"quote_analyzer\": \"not_a_real_analyzer\"}) ON title"
                + " WITH { \"analyzer\": \"whitespace\" }",
            containsString("[not_a_real_analyzer] is not a registered analyzer")
        );
    }

    /** A mapping name this node cannot build falls back. Index-local names never reach this path. */
    public void testHighlightMappingAnalyzerUnknownOnNodeFallsBack() {
        supportsHighlight(analyzer().addIndex("test", "mapping-text-custom-analyzer.json").stripErrorPrefix(true)).query(
            "FROM test | HIGHLIGHT \"fox\" ON title"
        );
        assertWarnings(mappingAnalyzerFallbackWarning("title", "my_index_analyzer"));
    }

    public void testHighlightRejectsInvalidQueries() {
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"x\" ON salary",
            containsString("HIGHLIGHT ON field [salary] must be [text] or [keyword], found [integer]")
        );
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"x\" ON still_hired",
            containsString("HIGHLIGHT ON field [still_hired] must be [text] or [keyword], found [boolean]")
        );
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"x\" ON hire_date",
            containsString("HIGHLIGHT ON field [hire_date] must be [text] or [keyword], found [datetime]")
        );
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"x\" ON emp_no WITH { \"number_of_fragments\": 2 }",
            containsString("HIGHLIGHT ON field [emp_no] must be [text] or [keyword], found [integer]")
        );
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"fox AND\" ON first_name",
            containsString("Invalid query [fox AND] in HIGHLIGHT: Failed to parse query [fox AND]")
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT category > 5 ON title",
            containsString("HIGHLIGHT query must be a full-text function (MATCH, MATCH_PHRASE, QSTR, KQL) or a boolean combination of them")
        );
        // KNN is a full-text function with no lexical form to highlight, alone or inside a boolean.
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT KNN(vector, [1, 2, 3]) ON title",
            containsString("HIGHLIGHT query must be a full-text function (MATCH, MATCH_PHRASE, QSTR, KQL)")
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT MATCH(title, \"fox\") OR KNN(vector, [1, 2, 3]) ON title",
            containsString("HIGHLIGHT query must be a full-text function (MATCH, MATCH_PHRASE, QSTR, KQL)")
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT MATCH(title, \"fox\") ON body",
            containsString("HIGHLIGHT query field [title] is not in ON fields [body]")
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT MATCH_PHRASE(title, \"quick fox\") ON body",
            containsString("HIGHLIGHT query field [title] is not in ON fields [body]")
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT QSTR(\"fox\", {\"default_field\": \"title\"}) ON body",
            containsString("HIGHLIGHT query field [title] is not in ON fields [body]")
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT QSTR(\"fox\", {\"fields\": [\"body\", \"title^2\"]}) ON body",
            containsString("HIGHLIGHT query field [title] is not in ON fields [body]")
        );
        // a wildcard in default_field or fields must match an ON field, which is what translation resolves it against
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT QSTR(\"fox\", {\"fields\": [\"ti*\"]}) ON title");
        supportsHighlight(fullText()).query("FROM test | HIGHLIGHT QSTR(\"fox\", {\"default_field\": \"ti*\"}) ON title");
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT QSTR(\"fox\", {\"fields\": [\"bo*\"]}) ON title",
            containsString("HIGHLIGHT query field pattern [bo*] matches none of the ON fields [title]")
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT QSTR(\"fox\", {\"default_field\": \"bo*\"}) ON title",
            containsString("HIGHLIGHT query field pattern [bo*] matches none of the ON fields [title]")
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT \"title:fox\" ON body",
            allOf(containsString("in HIGHLIGHT:"), containsString("field [title] is not one of the searchable fields [body]"))
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT QSTR(\"title:fox\") ON body",
            allOf(containsString("in HIGHLIGHT:"), containsString("field [title] is not one of the searchable fields [body]"))
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT KQL(\"title: fox\") ON body",
            allOf(containsString("in HIGHLIGHT:"), containsString("field [title] is not one of the searchable fields [body]"))
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT \"body:fox OR tags:dog\" ON title",
            allOf(containsString("in HIGHLIGHT:"), containsString("field [body] is not one of the searchable fields [title]"))
        );
        supportsHighlight(fullText()).error(
            "FROM test | HIGHLIGHT QSTR(\"body:fox OR tags:dog\") ON title",
            allOf(containsString("in HIGHLIGHT:"), containsString("field [body] is not one of the searchable fields [title]"))
        );
        supportsHighlight(fullText()).error("FROM test | HIGHLIGHT KQL(\"title: (fox\") ON title", containsString("in HIGHLIGHT:"));
        supportsHighlight(fullText()).error(
            "FROM test | STATS c = COUNT(*) | HIGHLIGHT MATCH(title, \"fox\") ON title",
            containsString("Unknown column [title]")
        );
    }

    public void testHighlightRejectedOnOlderTransportVersion() {
        defaultAnalyzer().minimumTransportVersion(TransportVersionUtils.randomVersionNotSupporting(Highlight.ESQL_HIGHLIGHT))
            .error(
                "FROM test | HIGHLIGHT \"search\" ON first_name",
                containsString("HIGHLIGHT is not supported on every participating node")
            );
    }

    public void testDenseVectorRejectedOnOlderTransportVersion() {
        defaultAnalyzer().addAnalysisTestsInferenceResolution()
            .minimumTransportVersion(TransportVersionUtils.randomVersionNotSupporting(DenseVector.ESQL_DENSE_VECTOR_COMMAND_MIN_VERSION))
            .error(
                Strings.format("FROM test | DENSE_VECTOR first_name WITH { \"inference_id\": \"%s\" }", TEXT_EMBEDDING_INFERENCE_ID),
                containsString("DENSE_VECTOR is not supported on every participating node")
            );
    }

    public void testDecisionRejectedOnOlderTransportVersion() {
        assumeTrue("DECISION command required", EsqlCapabilities.Cap.DECISION_COMMAND.isEnabled());
        defaultAnalyzer().addAnalysisTestsInferenceResolution()
            .minimumTransportVersion(TransportVersionUtils.randomVersionNotSupporting(Decision.ESQL_DECISION_COMMAND))
            .error(
                "FROM test | DECISION p = PREDICATE(\"P?\") ON first_name WITH { \"inference_id\": \"decision-inference-id\" }",
                containsString("DECISION is not supported on every participating node")
            );
    }

    private void assertInvalidHighlightOption(String optionName, String optionValue) {
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"search\" ON first_name WITH { \"" + optionName + "\": \"" + optionValue + "\" }",
            containsString("Invalid value [" + optionValue + "] for option [" + optionName + "] in HIGHLIGHT")
        );
    }

    // optionValue is inlined verbatim into the query, so numbers are bare (e.g. "0.9") and strings include quotes
    // (e.g. "\"far\"").
    private void assertInvalidHighlightOptionValue(String optionName, String optionValue, Matcher<String> messageMatcher) {
        supportsHighlight(defaultAnalyzer()).error(
            "FROM test | HIGHLIGHT \"search\" ON first_name WITH { \"" + optionName + "\": " + optionValue + " }",
            allOf(containsString("Invalid value for option [" + optionName + "] in HIGHLIGHT"), messageMatcher)
        );
    }

    /**
     * A second {@code STATS} on a time-series pipeline becomes a regular {@link org.elasticsearch.xpack.esql.plan.logical.Aggregate};
     * {@code WITHOUT} is only valid on {@link org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate} until non-TS support exists.
     */
    public void testWithoutOnlyInTimeSeriesStats() {
        assumeTrue("requires WITHOUT grouping", EsqlCapabilities.Cap.ESQL_WITHOUT_GROUPING.isEnabled());
        k8s().error("""
            FROM k8s
            | STATS mc = max(network.cost) BY cluster, pod, region
            | STATS d = sum(mc) BY WITHOUT(region)
            """, containsString("WITHOUT is only supported in time-series queries (i.e. TS | ...) at the moment"));
    }

    private TestAnalyzer defaultAnalyzer() {
        return analyzer().addDefaultIndex().stripErrorPrefix(true);
    }

    private TestAnalyzer analyzerWithLanguagesLookup() {
        return defaultAnalyzer().addLanguagesLookup();
    }

    private TestAnalyzer fullText() {
        return analyzer().addIndex("test", "mapping-full_text_search.json").stripErrorPrefix(true);
    }

    private TestAnalyzer fullTextTimeSeries() {
        return analyzer().addIndex("test", "mapping-full_text_search.json", IndexMode.TIME_SERIES).stripErrorPrefix(true);
    }

    private TestAnalyzer sampleData() {
        return analyzer().addIndex("test", "mapping-sample_data.json").stripErrorPrefix(true);
    }

    private TestAnalyzer oddSampleData() {
        return analyzer().addIndex("test", "mapping-odd-timestamp.json").stripErrorPrefix(true);
    }

    private TestAnalyzer tsdb() {
        return analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .stripErrorPrefix(true)
            .minimumTransportVersion(DimensionValues.DIMENSION_VALUES_VERSION);
    }

    private TestAnalyzer k8s() {
        return analyzer().addK8s().stripErrorPrefix(true);
    }

    private TestAnalyzer k8sDownsampled() {
        return analyzer().addK8sDownsampled().stripErrorPrefix(true);
    }

    private TestAnalyzer lookupJoinFullText() {
        return analyzer().addDefaultIndex()
            .addLanguagesLookup()
            .minimumTransportVersion(ESQL_LOOKUP_JOIN_FULL_TEXT_FUNCTION)
            .stripErrorPrefix(true);
    }

    /**
     * HIGHLIGHT is rejected outright below {@link Highlight#ESQL_HIGHLIGHT}, so its tests must pin a version that
     * supports it rather than take the randomized default.
     */
    private static TestAnalyzer supportsHighlight(TestAnalyzer analyzer) {
        return analyzer.minimumTransportVersion(Highlight.ESQL_HIGHLIGHT);
    }

    /**
     * Derived HIGHLIGHT query/fields are rejected below
     * {@link Highlight#ESQL_HIGHLIGHT_IMPLICIT_QUERY_AND_FIELDS}, so implicit-form tests must pin that version.
     */
    private static TestAnalyzer supportsHighlightImplicit(TestAnalyzer analyzer) {
        return analyzer.minimumTransportVersion(Highlight.ESQL_HIGHLIGHT_IMPLICIT_QUERY_AND_FIELDS);
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }
}
