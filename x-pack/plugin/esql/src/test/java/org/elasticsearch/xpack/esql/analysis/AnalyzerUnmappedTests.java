/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.rules.DetermineUnmappedFieldsToKeep;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedTimestamp;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.CompactMultiTypeEsField;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedSingleTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.AbstractConvertFunction;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsAttribute;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.session.IndexResolver;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.hamcrest.Matcher;
import org.hamcrest.Matchers;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static java.util.Collections.emptyMap;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.loadMapping;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.unboundLogicalOptimizerContext;
import static org.elasticsearch.xpack.esql.analysis.Analyzer.MAX_LISTED_NON_LOADABLE_PUNKS;
import static org.elasticsearch.xpack.esql.analysis.Analyzer.nonLoadablePunksWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.fieldCapabilitiesIndexResponse;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.fieldResponseMap;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.indexResolutions;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.mergedResolution;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;

// @TestLogging(value = "org.elasticsearch.xpack.esql:TRACE", reason = "debug")
public class AnalyzerUnmappedTests extends AnalyzerUnmappedTestBase {

    public AnalyzerUnmappedTests(VersionMode versionMode) {
        super(versionMode);
    }

    /**
     * Query suffixes that use the unsupported type-conflict field [message] in different commands.
     * Each type conflict test iterates over these to verify the error is raised regardless of how the field is used.
     */
    private static final String[] TYPE_CONFLICT_QUERY_SUFFIXES = new String[] {
        "| SORT message",
        "| EVAL x = message",
        "| WHERE message IS NOT NULL" };

    private static final Set<DataType> NO_IMPLICIT_KEYWORD_CONVERTER_PUNK_TYPES = Set.of(
        DataType.AGGREGATE_METRIC_DOUBLE,
        DataType.COUNTER_DOUBLE,
        DataType.COUNTER_INTEGER,
        DataType.COUNTER_LONG,
        DataType.DENSE_VECTOR,
        DataType.EXPONENTIAL_HISTOGRAM,
        DataType.FLATTENED,
        DataType.HISTOGRAM,
        DataType.PARTIAL_AGG,
        DataType.TDIGEST,
        DataType.TEXT
    );

    public void testFailKeepAndNonMatchingStar() {
        assertUnmappedFailure(test(), """
            FROM test
            | KEEP does_not_exist_field*
            """, "No matches found for pattern [does_not_exist_field*]");
    }

    public void testFailKeepAndMatchingAndNonMatchingStar() {
        assertUnmappedFailure(test(), """
            FROM test
            | KEEP emp_*, does_not_exist_field*
            """, "No matches found for pattern [does_not_exist_field*]");
    }

    public void testFailAfterKeep() {
        assertUnmappedFailure(test(), """
            FROM test
            | KEEP emp_*
            | EVAL x = does_not_exist_field + 1
            """, "Unknown column [does_not_exist_field]");
    }

    public void testFailEvalAfterDrop() {
        assertUnmappedFailure(test(), """
            FROM test
            | DROP does_not_exist_field
            | EVAL x = does_not_exist_field + 1
            """, "3:12: Unknown column [does_not_exist_field]");
    }

    // A DROP wildcard matching an existing but unsupported-typed field (which reports resolved()==false) must still drop it under
    // nullify/load (so not be mistaken for a non-matching pattern and skipped).
    public void testDropWildcardMatchingUnsupportedField() {
        TestAnalyzer analyzer = analyzer().addIndex("test", "mapping-multi-field-variation.json");
        for (Function<String, String> setUnmapped : List.<Function<String, String>>of(
            AnalyzerUnmappedTestBase::setUnmappedNullify,
            AnalyzerUnmappedTestBase::setUnmappedLoad
        )) {
            assertThat(
                Expressions.names(analyzer.statement(setUnmapped.apply("FROM test | DROP unsupp*")).output()),
                equalTo(Expressions.names(analyzer.statement(setUnmapped.apply("FROM test | DROP unsupported")).output()))
            );
        }
    }

    public void testFailFilterAfterDrop() {
        assertUnmappedFailure(test(), """
            FROM test
            | WHERE emp_no > 1000
            | DROP emp_no
            | WHERE emp_no < 2000
            """, "line 4:9: Unknown column [emp_no]");
    }

    public void testFailDropThenKeep() {
        assertUnmappedFailure(test(), """
            FROM test
            | DROP does_not_exist_field
            | KEEP does_not_exist_field
            """, "line 3:8: Unknown column [does_not_exist_field]");
    }

    public void testFailDropThenEval() {
        assertUnmappedFailure(test(), """
            FROM test
            | DROP does_not_exist_field
            | EVAL does_not_exist_field + 2
            """, "line 3:8: Unknown column [does_not_exist_field]");
    }

    public void testFailEvalThenDropThenEval() {
        assertUnmappedFailure(test(), """
            FROM test
            | KEEP does_not_exist_field
            | EVAL x = does_not_exist_field::LONG + 1
            | WHERE x IS NULL
            | DROP does_not_exist_field
            | EVAL does_not_exist_field::LONG + 2
            """, "line 6:8: Unknown column [does_not_exist_field]");
    }

    public void testFailStatsThenKeep() {
        assertUnmappedFailure(test(), """
            FROM test
            | STATS cnd = COUNT(*)
            | KEEP does_not_exist_field
            """, "line 3:8: Unknown column [does_not_exist_field]");
    }

    public void testFailStatsThenKeepShadowing() {
        assertUnmappedFailure(test(), """
            FROM test
            | STATS count(*)
            | EVAL foo = emp_no
            """, "line 3:14: Unknown column [emp_no]");
    }

    public void testFailStatsThenEval() {
        assertUnmappedFailure(test(), """
            FROM test
            | STATS cnt = COUNT(*)
            | EVAL x = does_not_exist_field + cnt
            """, "line 3:12: Unknown column [does_not_exist_field]");
    }

    public void testFailAfterUnionAllOfStats() {
        assertUnmappedFailure(test(), """
            FROM
                (FROM test
                 | STATS c = COUNT(*))
            | SORT does_not_exist
            """, "line 4:8: Unknown column [does_not_exist]");
    }

    // load now supports subqueries (#142033): outer-only does_not_exist1/2 load in all branches (null-filled where dropped, e.g. the
    // STATS branch) and the statement analyzes successfully (LOOKUP JOIN inside a branch is fine).
    public void testSubquerysMixAndLookupJoinLoad() {

        test().addLanguages().addSampleData().addLanguagesLookup().statement(setUnmappedLoad("""
            FROM test,
                (FROM languages
                 | WHERE language_code > 10
                 | RENAME language_name as languageName),
                (FROM sample_data
                | STATS max(@timestamp)),
                (FROM test
                | EVAL language_code = languages
                | LOOKUP JOIN languages_lookup ON language_code)
            | WHERE emp_no > 10000 OR does_not_exist1::LONG < 10
            | STATS COUNT(*) BY emp_no, language_code, does_not_exist2
            | RENAME emp_no AS empNo, language_code AS languageCode
            | MV_EXPAND languageCode
            """));
    }

    public void testFailSubquerysWithNoMainAndStatsOnlyNullify() {
        assertUnmappedFailure(analyzer().addLanguages(), """
            FROM
                (FROM languages
                 | STATS c = COUNT(*) BY emp_no, does_not_exist1),
                (FROM languages
                 | STATS a = AVG(salary::LONG))
            | WHERE does_not_exist2::LONG < 10
            """, "line 6:9: Unknown column [does_not_exist2], did you mean [does_not_exist1]?");
    }

    public void testFailSubquerysWithNoMainAndStatsOnlyLoad() {
        assertUnmappedFailure(analyzer().addLanguages(), """
            FROM
                (FROM languages
                 | STATS c = COUNT(*) BY emp_no, does_not_exist1),
                (FROM languages
                 | STATS a = AVG(salary::LONG))
            | WHERE does_not_exist2::LONG < 10
            """, "line 6:9: Unknown column [does_not_exist2], did you mean [does_not_exist1]?");
    }

    public void testFailAfterForkOfStats() {
        assertUnmappedFailure(test(), """
            FROM test
            | WHERE does_not_exist1 IS NULL
            | FORK (STATS c = COUNT(*))
                   (STATS d = AVG(salary))
                   (DISSECT hire_date::KEYWORD "%{year}-%{month}-%{day}T"
                    | STATS x = MIN(year::LONG), y = MAX(month::LONG) WHERE year::LONG > 1000 + does_not_exist2::DOUBLE)
            | EVAL e = does_not_exist3 + 1
            """, "line 7:12: Unknown column [does_not_exist3]");
    }

    public void testFailMetadataFieldInKeep() {
        for (String field : MetadataAttribute.ATTRIBUTES_MAP.keySet()) {
            assertUnmappedFailure(test(), "FROM test | KEEP " + field, "Unknown column [" + field + "]");
        }
    }

    public void testFailMetadataFieldInEval() {
        for (String field : MetadataAttribute.ATTRIBUTES_MAP.keySet()) {
            assertUnmappedFailure(test(), "FROM test | EVAL x = " + field, "Unknown column [" + field + "]");
        }
    }

    public void testFailMetadataFieldInWhere() {
        for (String field : MetadataAttribute.ATTRIBUTES_MAP.keySet()) {
            assertUnmappedFailure(test(), "FROM test | WHERE " + field + " IS NOT NULL", "Unknown column [" + field + "]");
        }
    }

    public void testFailMetadataFieldInSort() {
        for (String field : MetadataAttribute.ATTRIBUTES_MAP.keySet()) {
            assertUnmappedFailure(test(), "FROM test | SORT " + field, "Unknown column [" + field + "]");
        }
    }

    public void testFailMetadataFieldInStats() {
        for (String field : MetadataAttribute.ATTRIBUTES_MAP.keySet()) {
            assertUnmappedFailure(test(), "FROM test | STATS x = COUNT(" + field + ")", "Unknown column [" + field + "]");
        }
    }

    public void testFailMetadataFieldInRename() {
        for (String field : MetadataAttribute.ATTRIBUTES_MAP.keySet()) {
            assertUnmappedFailure(test(), "FROM test | RENAME " + field + " AS renamed", "Unknown column [" + field + "]");
        }
    }

    public void testFailMetadataFieldAfterStats() {
        assertUnmappedFailure(test(), """
            FROM test
            | STATS c = COUNT(*)
            | KEEP _score
            """, "Unknown column [_score]");
    }

    public void testFailMetadataFieldInFork() {
        assertUnmappedFailure(test(), """
            FROM test
            | FORK (WHERE _score > 1)
                   (WHERE salary > 50000)
            """, "Unknown column [_score]");
    }

    public void testFailMetadataFieldInSubquery() {
        assertUnmappedFailure(test(), """
            FROM
                (FROM test
                 | WHERE _score > 1)
            """, "Unknown column [_score]");
    }

    /**
     * {@snippet lang="text":
     * Limit[1000[INTEGER],false,false]
     * \_Project[[_score{m}#5]]
     *   \_EsRelation[test][_meta_field{f}#11, emp_no{f}#5, ...]
     * }
     */
    public void testMetadataFieldDeclaredNullify() {
        // This isn't gilded since it would just create a bunch of clutter due to nesting.
        for (String field : MetadataAttribute.ATTRIBUTES_MAP.keySet()) {
            var plan = test().statement(setUnmappedNullify("FROM test METADATA " + field + " | KEEP " + field));

            var limit = as(plan, Limit.class);
            assertThat(limit.limit().fold(FoldContext.small()), is(1000));

            var project = as(limit.child(), Project.class);
            assertThat(project.projections(), hasSize(1));
            assertThat(Expressions.name(project.projections().getFirst()), is(field));
            assertThat(project.projections().getFirst(), instanceOf(MetadataAttribute.class));

            // No Eval(NULL) — the field was resolved via METADATA, not nullified
            var relation = as(project.child(), EsRelation.class);
            assertThat(relation.indexPattern(), is("test"));
        }
    }

    /**
     * {@snippet lang="text":
     * Limit[1000[INTEGER],false,false]
     * \_Project[[_score{m}#5]]
     *   \_EsRelation[test][_meta_field{f}#11, emp_no{f}#5, ...]
     * }
     */
    public void testMetadataFieldDeclaredLoad() {
        // This isn't gilded since it would just create a bunch of clutter due to nesting.
        for (String field : MetadataAttribute.ATTRIBUTES_MAP.keySet()) {
            var plan = test().statement(setUnmappedLoad("FROM test METADATA " + field + " | KEEP " + field));

            var limit = as(plan, Limit.class);
            assertThat(limit.limit().fold(FoldContext.small()), is(1000));

            var project = as(limit.child(), Project.class);
            assertThat(project.projections(), hasSize(1));
            assertThat(Expressions.name(project.projections().getFirst()), is(field));
            assertThat(project.projections().getFirst(), instanceOf(MetadataAttribute.class));

            // The field was resolved via METADATA, not loaded as an unmapped field into EsRelation
            var relation = as(project.child(), EsRelation.class);
            assertThat(relation.indexPattern(), is("test"));
        }
    }

    public void testChangedTimestmapFieldWithRate() {
        analyzer().addK8sDownsampled().statementError(setUnmappedNullify("""
            TS k8s
            | RENAME @timestamp AS newTs
            | STATS max(rate(network.total_cost)) BY tbucket = BUCKET(newTs, 1hour)
            """), containsString("3:13: [rate(network.total_cost)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX));

        analyzer().addK8sDownsampled().statementError(setUnmappedNullify("""
            TS k8s
            | DROP @timestamp
            | STATS max(rate(network.total_cost))
            """), containsString("3:13: [rate(network.total_cost)] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX));
    }

    public void testLoadModeAllowsFork() {
        test().statement(setUnmappedLoad("FROM test | FORK (WHERE emp_no > 1) (WHERE emp_no < 100)"));
    }

    public void testLoadModeAllowsForkWithStats() {
        test().statement(setUnmappedLoad("FROM test | FORK (STATS c = COUNT(*)) (STATS d = AVG(salary))"));
    }

    // The field that a grouping alias reads is an input field, even when the alias has the same name. The Aggregate also exports
    // the alias, which is not a field to load.
    public void testLoadModeGroupingAliasReadsUnmappedFieldOfTheSameName() {
        assertGroupingAliasReadsUnmappedFieldOfTheSameName(
            setUnmappedLoad("FROM test | STATS c = COUNT(*) BY does_not_exist = TO_UPPER(does_not_exist)")
        );
    }

    public void testLoadAllModeGroupingAliasReadsUnmappedFieldOfTheSameName() {
        assertGroupingAliasReadsUnmappedFieldOfTheSameName(
            setUnmappedLoadAll("FROM test | STATS c = COUNT(*) BY does_not_exist = TO_UPPER(does_not_exist)")
        );
    }

    public void testNullifyModeGroupingAliasReadsUnmappedFieldOfTheSameName() {
        assertGroupingAliasReadsUnmappedFieldOfTheSameName(
            setUnmappedNullify("FROM test | STATS c = COUNT(*) BY does_not_exist = TO_UPPER(does_not_exist)")
        );
    }

    /**
     * An INLINE STATS has its groupings among its aggregates as well. The name in the definition of a grouping is a name of the
     * input there too, and no reference to the grouping, so it is an unmapped field like in a STATS.
     */
    public void testInlineStatsGroupingAliasReadsUnmappedFieldOfTheSameName() {
        String query = "FROM test | INLINE STATS c = COUNT(*) BY does_not_exist = TO_UPPER(does_not_exist)";
        for (String statement : List.of(setUnmappedNullify(query), setUnmappedLoad(query))) {
            LogicalPlan plan = test().statement(statement);
            assertThat(statement, columnType(plan, "does_not_exist"), equalTo(DataType.KEYWORD));
            assertThat(statement, relationFields(plan), hasItem("does_not_exist"));
        }
        // An aggregate reads the grouping under that name
        String aggregateOfTheGrouping = "FROM test | INLINE STATS c = MAX(does_not_exist) BY does_not_exist = TO_UPPER(does_not_exist)";
        assertThat(columnType(test().statement(setUnmappedNullify(aggregateOfTheGrouping)), "c"), equalTo(DataType.KEYWORD));
        assertThat(columnType(test().statement(setUnmappedLoad(aggregateOfTheGrouping)), "c"), equalTo(DataType.KEYWORD));
        // The branch with the INLINE STATS has the grouping under that name, and the other one the nullified field
        test().statementError(
            setUnmappedNullify("FROM test | FORK (" + query.substring("FROM test | ".length()) + ") (WHERE true)"),
            containsString("Column [does_not_exist] has conflicting data types in FORK branches: [NULL] and [KEYWORD]")
        );
    }

    /**
     * A name that an earlier field of the same EVAL defines is that field, also before the field is resolved, be it for an unmapped
     * field in it or for a cast of its arguments: nothing is nullified or loaded under the name of the field.
     */
    public void testNameOfAnEarlierEvalFieldIsNoUnmappedField() {
        for (String fields : List.of(
            "a = does_not_exist, b = a",
            "a = TO_UPPER(does_not_exist), b = CONCAT(a, \"x\"), c = CONCAT(a, b)",
            "a = hire_date > \"2020-01-01\", b = a AND does_not_exist IS NULL",
            "emp_no = does_not_exist, b = emp_no"
        )) {
            for (String statement : List.of(
                setUnmappedNullify("FROM test | EVAL " + fields),
                setUnmappedLoad("FROM test | EVAL " + fields)
            )) {
                List<String> relationFields = relationFields(test().statement(statement));
                assertThat(statement, relationFields, hasItem("does_not_exist"));
                assertThat(statement, relationFields, allOf(not(hasItem("a")), not(hasItem("b"))));
            }
        }
        LogicalPlan loaded = test().statement(setUnmappedLoad("FROM test | EVAL a = does_not_exist, b = a"));
        assertThat(columnType(loaded, "b"), equalTo(DataType.KEYWORD));
    }

    /**
     * A reference to an earlier field of the same EVAL that cannot be resolved is an unknown column, as it is without the setting.
     * The name is the name of that field, so nothing is nullified or loaded for it.
     */
    public void testNameOfAnEvalFieldThatCannotBeResolvedIsUnknown() {
        assertUnmappedFailure(
            test(),
            "FROM test | EVAL x = first_name + 1, y = x * 2",
            "first argument of [first_name + 1] must be [date_nanos, datetime, numeric or dense_vector], found value [first_name]",
            "Unknown column [x]"
        );
        assertUnmappedFailure(test(), "FROM test | EVAL x = _id, y = x", "Unknown column [_id]", "Unknown column [x]");
        assertUnmappedFailure(
            test(),
            "FROM test | DROP does_not* | EVAL a = does_not_exist, b = a",
            "Unknown column [does_not_exist]",
            "Unknown column [a]"
        );
        // The field that is loaded is a keyword, which [+] does not take
        test().statementError(
            setUnmappedLoad("FROM test | EVAL x = does_not_exist + 1, y = x * 2"),
            allOf(containsString("found value [does_not_exist] type [keyword]"), containsString("Unknown column [x]"))
        );
    }

    /**
     * What the renamings of a RENAME leave unresolved is resolved against the input of the command. So a name that an earlier
     * renaming has renamed away is an unmapped field, where it is an error without the setting.
     */
    public void testRenameOfANameThatIsRenamedAwayReadsTheUnmappedField() {
        for (String renamings : List.of("emp_no AS a, a AS b, a AS c | KEEP b, c", "emp_no AS a, a AS emp_no, a AS c | KEEP emp_no, c")) {
            test().error("FROM test | RENAME " + renamings, containsString("and is no longer available [a AS c]"));

            LogicalPlan nullified = test().statement(setUnmappedNullify("FROM test | RENAME " + renamings));
            assertThat(renamings, columnType(nullified, "c"), equalTo(DataType.NULL));
            assertThat(renamings, relationFields(nullified), hasItem("a"));

            LogicalPlan loaded = test().statement(setUnmappedLoad("FROM test | RENAME " + renamings));
            assertThat(renamings, columnType(loaded, "c"), equalTo(DataType.KEYWORD));
            assertThat(renamings, relationFields(loaded), hasItem("a"));
        }
    }

    /**
     * A name that an earlier renaming of the same RENAME is yet to define, as it renames an unmapped field, is no unmapped field.
     */
    public void testRenameOfANameThatAnEarlierRenamingDefinesIsNoUnmappedField() {
        for (String renamings : List.of("does_not_exist AS b, b AS c", "does_not_exist AS b, b AS c, c AS d")) {
            for (String statement : List.of(
                setUnmappedNullify("FROM test | RENAME " + renamings),
                setUnmappedLoad("FROM test | RENAME " + renamings)
            )) {
                LogicalPlan plan = test().statement(statement);
                assertThat(statement, relationFields(plan), hasItem("does_not_exist"));
                assertThat(statement, relationFields(plan), allOf(not(hasItem("b")), not(hasItem("c"))));
                assertThat(statement, outputNames(plan), allOf(not(hasItem("does_not_exist")), not(hasItem("b"))));
            }
        }
    }

    private static List<String> relationFields(LogicalPlan plan) {
        return Expressions.names(EsqlTestUtils.singleValue(plan.collect(EsRelation.class)).output());
    }

    // A bare grouping that is named like an aliased grouping reads an input field, whichever of the two comes last. ES|QL keeps
    // the last one of the groupings with a name, and with a mapped field both orders are valid.
    public void testLoadModeBareGroupingNamedLikeAnAliasedGrouping() {
        for (String groupings : List.of(
            "does_not_exist = TO_UPPER(first_name), does_not_exist",
            "does_not_exist, does_not_exist = TO_UPPER(first_name)"
        )) {
            assertLoadsUnmappedField(setUnmappedLoad("FROM test | STATS c = COUNT(*) BY " + groupings), "does_not_exist");
            assertLoadsUnmappedField(setUnmappedLoadAll("FROM test | STATS c = COUNT(*) BY " + groupings), "does_not_exist");
            // Nullify has nothing to load: the query must analyze, and not fail with an unknown column.
            test().statement(setUnmappedNullify("FROM test | STATS c = COUNT(*) BY " + groupings)).collect(Aggregate.class);
        }
    }

    // Only what an Aggregate exports for its own aliases is not a field to load. A reference of another node that has the name
    // of such an alias is, as in a subquery whose STATS names an alias like an unmapped field that the outer query reads.
    public void testLoadModeReferenceOutsideAnAggregateNamedLikeItsGroupingAlias() {
        assertLoadsUnmappedField(
            setUnmappedLoad(
                "FROM test | WHERE does_not_exist IN (FROM test | STATS BY does_not_exist = TO_UPPER(first_name)) | KEEP does_not_exist"
            ),
            "does_not_exist"
        );
    }

    private void assertLoadsUnmappedField(String query, String field) {
        var relations = test().statement(query).collect(EsRelation.class);
        assertThat(
            "[" + field + "] is loaded from _source by the query: " + query,
            relations.stream().anyMatch(r -> Expressions.names(r.output()).contains(field)),
            is(true)
        );
    }

    private void assertGroupingAliasReadsUnmappedFieldOfTheSameName(String query) {
        var aggregates = test().statement(query).collect(Aggregate.class);
        assertThat(aggregates, hasSize(1));
        assertThat(Expressions.names(aggregates.get(0).output()), equalTo(List.of("c", "does_not_exist")));
    }

    // The field that a grouping alias reads is an input field, even when the alias has the same name, so it is loaded. An INLINE
    // STATS has each of its groupings in its aggregates a second time, and that copy is the grouping.
    public void testLoadModeInlineStatsGroupingAliasReadsUnmappedFieldOfTheSameName() {
        assertInlineStatsGroupingAliasReadsUnmappedFieldOfTheSameName(
            setUnmappedLoad("FROM test | INLINE STATS c = COUNT(*) BY does_not_exist = TO_UPPER(does_not_exist)"),
            DataType.KEYWORD,
            DataType.KEYWORD
        );
    }

    public void testLoadAllModeInlineStatsGroupingAliasReadsUnmappedFieldOfTheSameName() {
        assertInlineStatsGroupingAliasReadsUnmappedFieldOfTheSameName(
            setUnmappedLoadAll("FROM test | INLINE STATS c = COUNT(*) BY does_not_exist = TO_UPPER(does_not_exist)"),
            DataType.KEYWORD,
            DataType.KEYWORD
        );
    }

    public void testNullifyModeInlineStatsGroupingAliasReadsUnmappedFieldOfTheSameName() {
        assertInlineStatsGroupingAliasReadsUnmappedFieldOfTheSameName(
            setUnmappedNullify("FROM test | INLINE STATS c = COUNT(*) BY does_not_exist = TO_UPPER(does_not_exist)"),
            DataType.NULL,
            DataType.KEYWORD
        );
    }

    // The grouping has another type than the field it reads.
    public void testInlineStatsGroupingAliasOfAnotherTypeThanTheUnmappedFieldOfTheSameName() {
        String query = "FROM test | INLINE STATS c = COUNT(*) BY does_not_exist = LENGTH(does_not_exist) | SORT emp_no | KEEP c";
        assertInlineStatsGroupingAliasReadsUnmappedFieldOfTheSameName(setUnmappedLoad(query), DataType.KEYWORD, DataType.INTEGER);
        assertInlineStatsGroupingAliasReadsUnmappedFieldOfTheSameName(setUnmappedNullify(query), DataType.NULL, DataType.INTEGER);
    }

    // A grouping does not see the other groupings: a name in its definition is an input field, also when another grouping has that
    // name. This is the same for STATS and INLINE STATS, and for the copies of the groupings that INLINE STATS has in its aggregates.
    public void testGroupingAliasesNamedLikeTheUnmappedFieldsTheOtherReads() {
        for (String command : List.of("STATS", "INLINE STATS")) {
            for (String groupings : List.of(
                "a = TO_UPPER(does_not_exist), does_not_exist = TO_LOWER(a)",
                "a = TO_UPPER(b), b = TO_UPPER(a)",
                "does_not_exist = TO_UPPER(does_not_exist), does_not_exist = TO_LOWER(does_not_exist)"
            )) {
                for (String query : List.of(
                    setUnmappedNullify("FROM test | " + command + " c = COUNT(*) BY " + groupings),
                    setUnmappedLoad("FROM test | " + command + " c = COUNT(*) BY " + groupings)
                )) {
                    var aggregates = test().statement(query).collect(Aggregate.class);
                    assertThat(query, aggregates, hasSize(1));
                    Aggregate aggregate = aggregates.get(0);
                    var relation = as(aggregate.child(), EsRelation.class);
                    assertThat(query, aggregate.groupings(), hasSize(2));
                    for (Expression grouping : aggregate.groupings()) {
                        assertThat(query, grouping.references().size(), is(1));
                        assertThat(query, relation.outputSet().containsAll(grouping.references()), is(true));
                    }
                    if (command.equals("INLINE STATS")) {
                        assertThat(query, aggregate.aggregates().subList(1, 3), equalTo(aggregate.groupings()));
                    }
                }
            }
        }
    }

    // The definition of the grouping alias reads the input field, and an aggregate that has the name means the grouping, as it does
    // for a mapped field. This is the same for STATS and INLINE STATS.
    public void testAggregateOverGroupingAliasNamedLikeTheUnmappedFieldItReads() {
        for (String command : List.of("STATS", "INLINE STATS")) {
            for (String aggregation : List.of(
                "m = MAX(does_not_exist) BY does_not_exist = TO_UPPER(does_not_exist)",
                "m = SUM(does_not_exist) BY does_not_exist = does_not_exist + 1",
                "m = COUNT(*) WHERE does_not_exist IS NULL BY does_not_exist = TO_UPPER(does_not_exist)"
            )) {
                for (String query : List.of(
                    setUnmappedNullify("FROM test | " + command + " " + aggregation),
                    setUnmappedLoad(
                        "FROM test | " + command + " " + aggregation.replace("does_not_exist + 1", "does_not_exist::INTEGER + 1")
                    )
                )) {
                    var aggregates = test().statement(query).collect(Aggregate.class);
                    assertThat(query, aggregates, hasSize(1));
                    Aggregate aggregate = aggregates.get(0);
                    var relation = as(aggregate.child(), EsRelation.class);
                    var field = relation.output().stream().filter(a -> a.name().equals("does_not_exist")).findFirst().orElseThrow();
                    var grouping = as(aggregate.groupings().get(0), Alias.class);
                    assertThat(query, grouping.child().references().contains(field), is(true));
                    var m = as(aggregate.aggregates().get(0), Alias.class);
                    assertThat(query, m.name(), is("m"));
                    assertThat(query, Expressions.names(m.child().references()), equalTo(List.of("does_not_exist")));
                    assertThat(query, m.child().references().contains(grouping.toAttribute()), is(true));
                }
            }
        }
    }

    // In a FORK branch the nullified field of the grouping reaches the other branch as NULL, while the grouping is a KEYWORD. This
    // fails the same way for STATS and INLINE STATS.
    public void testNullifyModeGroupingAliasReadsUnmappedFieldOfTheSameNameInFork() {
        for (String command : List.of("STATS", "INLINE STATS")) {
            test().statementError(
                setUnmappedNullify(
                    "FROM test | FORK (" + command + " c = COUNT(*) BY does_not_exist = TO_UPPER(does_not_exist)) (WHERE true)"
                ),
                containsString("Column [does_not_exist] has conflicting data types in FORK branches: [NULL] and [KEYWORD]")
            );
        }
    }

    /**
     * Asserts that the unmapped field that the grouping alias of the same name reads is added to the relation with
     * {@code fieldType}, that the grouping and its copy in the aggregates read it, and that the INLINE STATS outputs the grouping,
     * of {@code groupingType}, in place of the field.
     */
    private void assertInlineStatsGroupingAliasReadsUnmappedFieldOfTheSameName(String query, DataType fieldType, DataType groupingType) {
        var inlineStats = test().statement(query).collect(InlineStats.class);
        assertThat(inlineStats, hasSize(1));
        var aggregate = as(inlineStats.get(0).child(), Aggregate.class);
        var relation = as(aggregate.child(), EsRelation.class);

        List<Attribute> added = relation.output().stream().filter(a -> a.name().equals("does_not_exist")).toList();
        assertThat(added, hasSize(1));
        var field = as(added.get(0), FieldAttribute.class);
        assertThat(field.dataType(), is(fieldType));

        assertThat(aggregate.groupings(), hasSize(1));
        var grouping = as(aggregate.groupings().get(0), Alias.class);
        assertThat(grouping.name(), is("does_not_exist"));
        assertThat(grouping.child().references().contains(field), is(true));
        assertThat(Expressions.names(aggregate.output()), equalTo(List.of("c", "does_not_exist")));
        assertThat(aggregate.aggregates().getLast(), equalTo(grouping));

        List<String> expectedNames = new ArrayList<>(Expressions.names(relation.output()));
        expectedNames.remove("does_not_exist");
        expectedNames.addAll(List.of("c", "does_not_exist"));
        List<Attribute> output = inlineStats.get(0).output();
        assertThat(Expressions.names(output), equalTo(expectedNames));
        assertThat(output.get(output.size() - 2).dataType(), is(DataType.LONG));
        assertThat(output.getLast().dataType(), is(groupingType));
        assertThat(output.getLast().id(), is(grouping.id()));
    }

    public void testLoadModeAllowsForkWithMultipleBranches() {
        test().statement(setUnmappedLoad("FROM test | FORK (WHERE emp_no > 1) (WHERE emp_no < 100) (WHERE salary > 50000)"));
    }

    public void testLoadModeAllowsForkAfterLinearPipeline() {
        test().statement(setUnmappedLoad("FROM test | WHERE emp_no > 1 | FORK (WHERE salary > 50000) (WHERE salary < 30000)"));
    }

    public void testLoadModeAllowsForkWithUnmappedFieldInBranch() {
        test().statement(setUnmappedLoad("FROM test | FORK (KEEP emp_no, does_not_exist) (WHERE salary > 50000)"));
    }

    // A DROP of an unmapped field materializes it in the sibling branch (#152843); on a multi-FORK plan that new alignment runs before
    // FORK verification, so this guards that it degrades to the clean single-FORK rejection rather than throwing from resolveMergePlan.
    public void testLoadModeRejectsMultipleForksWithDroppedUnmappedField() {
        partialMappingTest().statementError(setUnmappedLoad("""
            FROM partial_mapping_sample_data
            | FORK (DROP unmapped_message) (WHERE true)
            | FORK (WHERE true) (WHERE true)
            """), containsString("Only a single FORK command is supported, but found multiple"));
    }

    // Same guard as above for a FORK nested inside a FORK branch: the outer branch drops the unmapped field ahead of the inner FORK,
    // so both the outer sibling materialization and the nesting are seen before the single-FORK rejection fires.
    public void testLoadModeRejectsNestedForkWithDroppedUnmappedField() {
        partialMappingTest().statementError(setUnmappedLoad("""
            FROM partial_mapping_sample_data
            | FORK (DROP unmapped_message | FORK (WHERE true) (WHERE true)) (WHERE true)
            """), containsString("Only a single FORK command is supported, but found multiple"));
    }

    public void testLoadModeAllowsSubqueryUnionForkWithDroppedUnmappedField() {
        partialMappingTest().statement(setUnmappedLoad("""
            FROM (FROM partial_mapping_sample_data),(FROM partial_mapping_sample_data)
            | FORK (DROP unmapped_message) (WHERE true)
            """));
    }

    public void testNullifyLookupJoinExpressionWithNullifiedFields() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_ON_BOOLEAN_EXPRESSION.isEnabled()
        );
        for (var onClauseAndError : List.of(
            Tuple.tuple("does_not_exist == does_not_exist2", null),
            Tuple.tuple("emp_no == does_not_exist", null),
            Tuple.tuple("languages == language_code AND emp_no == does_not_exist", "emp_no == does_not_exist")
        )) {
            test().addLanguagesLookup()
                .statementError(
                    setUnmappedNullify("FROM test | LOOKUP JOIN languages_lookup ON " + onClauseAndError.v1()),
                    containsString(
                        "Unsupported join filter expression:"
                            + (onClauseAndError.v2() == null ? onClauseAndError.v1() : onClauseAndError.v2())
                    )
                );
        }
    }

    // Regression for #142026.
    public void testNullifyUnmappedFieldOutsideLookupJoinDoesNotPanic() {
        test().addLanguagesLookup()
            .statement(
                setUnmappedNullify(
                    "FROM test | EVAL language_code = languages | LOOKUP JOIN languages_lookup ON language_code | EVAL x = does_not_exist"
                )
            );
    }

    // Regression for #142026.
    public void testTwoLookupJoinsWhereFirstKeyUnknownDoesNotPanic() {
        test().addLanguagesLookup()
            .statementError(
                "FROM test | LOOKUP JOIN languages_lookup ON unknown_field | EVAL language_code = languages"
                    + " | LOOKUP JOIN languages_lookup ON language_code",
                containsString("Unknown column [unknown_field] in left side of join")
            );
    }

    // #142033 / PR #151750: an IN-subquery lowers to a semi-join; unmapped_fields="load" now materializes the field used as the
    // IN's left key on the join's left input, so it resolves like any other loaded field across the shapes below.
    public void testLoadModeLoadsUnmappedFieldAsInSubqueryLeftKey() {
        expectInSubqueryLeftKeyResolved("unmapped_message", """
            FROM partial_mapping_sample_data
            | WHERE unmapped_message IN (FROM partial_mapping_sample_data | WHERE message == "42" | KEEP unmapped_message)
            | KEEP message, unmapped_message
            """);
    }

    public void testLoadModeLoadsNonexistentFieldAsInSubqueryLeftKey() {
        expectInSubqueryLeftKeyResolved("nonexistent_field", """
            FROM partial_mapping_sample_data
            | WHERE nonexistent_field IN (FROM partial_mapping_sample_data | WHERE message == "42" | KEEP nonexistent_field)
            | KEEP message, nonexistent_field
            """);
    }

    public void testLoadModeLoadsUnmappedFieldAsNestedInSubqueryLeftKey() {
        expectInSubqueryLeftKeyResolved("unmapped_message", """
            FROM partial_mapping_sample_data
            | WHERE unmapped_message IN
                (FROM partial_mapping_sample_data
                 | WHERE unmapped_message IN (FROM partial_mapping_sample_data | WHERE message == "42" | KEEP unmapped_message)
                 | KEEP unmapped_message)
            | KEEP message, unmapped_message
            """);
    }

    public void testLoadModeLoadsUnmappedInSubqueryLeftKeyInsideSubqueryInFrom() {
        expectInSubqueryLeftKeyResolved("unmapped_message", """
            FROM (FROM partial_mapping_sample_data
                  | WHERE unmapped_message IN (FROM partial_mapping_sample_data | WHERE message == "42" | KEEP unmapped_message)
                  | KEEP message, unmapped_message),
                 (FROM partial_mapping_sample_data | WHERE message == "Connected to 10.1.0.3!" | KEEP message, unmapped_message)
            """);
    }

    public void testLoadModeLoadsUnmappedInSubqueryLeftKeyWithSubqueryInFromOnRhs() {
        expectInSubqueryLeftKeyResolved("unmapped_message", """
            FROM partial_mapping_sample_data
            | WHERE unmapped_message IN
                (FROM (FROM partial_mapping_sample_data | WHERE message == "42" | KEEP unmapped_message),
                      (FROM partial_mapping_sample_data | WHERE message == "Connected to 10.1.0.3!" | KEEP unmapped_message)
                 | KEEP unmapped_message)
            | KEEP message, unmapped_message
            """);
    }

    public void testLoadModeLoadsUnmappedInSubqueryLeftKeyAfterFork() {
        expectInSubqueryLeftKeyResolved("unmapped_message", """
            FROM partial_mapping_sample_data
            | FORK (WHERE message == "42")
                   (WHERE message == "Connected to 10.1.0.3!")
            | WHERE unmapped_message IN (FROM partial_mapping_sample_data
                                         | WHERE message == "42" OR message == "Connected to 10.1.0.3!"
                                         | KEEP unmapped_message)
            | KEEP message, unmapped_message
            """);
    }

    public void testLoadModeLoadsUnmappedInSubqueryLeftKeyInsideFork() {
        expectInSubqueryLeftKeyResolved("unmapped_message", """
            FROM partial_mapping_sample_data
            | FORK (WHERE unmapped_message IN (FROM partial_mapping_sample_data
                                               | WHERE message == "42"
                                               | KEEP unmapped_message)
                    | KEEP message, unmapped_message)
                   (WHERE message == "Connected to 10.1.0.3!" | KEEP message, unmapped_message)
            | KEEP message, unmapped_message
            """);
    }

    public void testForkSkipsInSubqueryUnmappedField() {
        for (String mode : List.of("nullify", "load", "LOAD_ALL")) {
            LogicalPlan plan = partialMappingTest().statement(Strings.format("""
                SET unmapped_fields="%s";
                FROM partial_mapping_sample_data
                | FORK (WHERE message IN (FROM partial_mapping_sample_data | WHERE foo IS NULL AND message == "42" | KEEP message))
                       (WHERE message == "Connected to 10.1.0.1!")
                """, mode));
            assertThat(mode, Expressions.names(plan.output()), not(hasItem("foo")));
            IndependentSubqueryJoin.forEachDownInMainScope(
                plan,
                EsRelation.class,
                esr -> assertThat(mode, Expressions.names(esr.output()), not(hasItem("foo")))
            );
        }
    }

    public void testForkMaterializedUnmappedFieldNamesSkipsInSubquery() {
        for (String mode : List.of("nullify", "load")) {
            LogicalPlan plan = partialMappingTest().statement(Strings.format("""
                SET unmapped_fields="%s";
                FROM partial_mapping_sample_data
                | FORK (WHERE message IN (FROM partial_mapping_sample_data | WHERE unmapped_message == "43" | KEEP message)
                        | EVAL unmapped_message = "from_eval")
                       (WHERE message == "Connected to 10.1.0.1!")
                """, mode));
            IndependentSubqueryJoin.forEachDownInMainScope(
                plan,
                EsRelation.class,
                esr -> assertThat(mode, Expressions.names(esr.output()), not(hasItem("unmapped_message")))
            );
        }
    }

    // FORK inside the IN subquery is rejected later (post-optimization); this asserts the left-key load itself resolves at analysis.
    public void testLoadModeLoadsUnmappedInSubqueryLeftKeyWithForkOnRhs() {
        expectInSubqueryLeftKeyResolved("unmapped_message", """
            FROM partial_mapping_sample_data
            | WHERE unmapped_message IN
                (FROM partial_mapping_sample_data
                 | FORK (WHERE message == "42")
                        (WHERE message == "Connected to 10.1.0.3!")
                 | KEEP unmapped_message)
            | KEEP message, unmapped_message
            """);
    }

    // #142033 / PR #151750 (ivancea): an outer subquery-in-FROM union combined with an IN-subquery whose RHS is itself a union.
    // The outer reference (unmapped_message via EVAL) must broadcast-load into the LHS union even when the RHS union's branches
    // transiently surface the same name (3a keeps then drops it; 3b never mentions it) — both must resolve.
    public void testLoadModeBroadcastsOuterRefAcrossSiblingUnionsWhenRhsSurfacesName() {
        expectInSubqueryLeftKeyResolved("unmapped_message", """
            FROM (FROM partial_mapping_sample_data | WHERE message == "42"),
                 (FROM partial_mapping_sample_data | WHERE message == "Connected to 10.1.0.1!")
            | WHERE message IN
                (FROM (FROM partial_mapping_sample_data | KEEP message, unmapped_message),
                      (FROM partial_mapping_sample_data | KEEP message, unmapped_message)
                 | KEEP message)
            | EVAL y = unmapped_message
            | KEEP message, y, unmapped_message
            """);
    }

    public void testLoadModeBroadcastsOuterRefAcrossSiblingUnionsWhenRhsHidesName() {
        expectInSubqueryLeftKeyResolved("unmapped_message", """
            FROM (FROM partial_mapping_sample_data | WHERE message == "42"),
                 (FROM partial_mapping_sample_data | WHERE message == "Connected to 10.1.0.1!")
            | WHERE message IN
                (FROM (FROM partial_mapping_sample_data | KEEP message),
                      (FROM partial_mapping_sample_data | KEEP message)
                 | KEEP message)
            | EVAL y = unmapped_message
            | KEEP message, y, unmapped_message
            """);
    }

    /**
     * Asserts {@code column} fully resolves under load: the plan resolves and {@code column} surfaces in the output. Where
     * {@code column} is an IN-subquery left key, it must resolve (not stay an {@code UnresolvedAttribute} masked by the RHS's
     * same-named column) — a loaded {@link FieldAttribute}, or a {@code ReferenceAttribute} to it once above a FORK/union. #142033.
     */
    private void expectInSubqueryLeftKeyResolved(String column, String query) {
        expectInSubqueryLeftKeyPlan(column, setUnmappedLoad(query));
    }

    private void expectInSubqueryLeftKeyPlan(String column, String queryWithSet) {
        LogicalPlan plan = partialMappingTest().statement(queryWithSet);
        assertThat("plan should be fully resolved once the IN left key loads from _source", plan.resolved(), is(true));
        assertThat("column [" + column + "] should be present in the resolved output", Expressions.names(plan.output()), hasItem(column));
        plan.forEachDown(AbstractInSubqueryJoin.class, join -> {
            for (Attribute leftKey : join.config().leftFields()) {
                if (leftKey.name().equals(column)) {
                    assertThat("IN left key [" + column + "] should be resolved", leftKey.resolved(), is(true));
                }
            }
        });
    }

    // Regression: multi-key LOOKUP JOIN where one key resolves and another doesn't in iteration 1.
    // Iteration 2 entered resolveUsingColumns with [resolved, unresolved] and crashed on the cast.
    public void testMultiKeyLookupJoinWithMixedResolution_doesNotPanic() {
        test().addLanguagesLookup()
            .statement(
                setUnmappedNullify(
                    "FROM test | EVAL language_code = languages "
                        + "| LOOKUP JOIN languages_lookup ON language_code, language_name "
                        + "| EVAL x = does_not_exist"
                )
            );
    }

    public void testLoadLookupJoinAfterFilter_Works() {
        test().addLanguagesLookup().statement(setUnmappedLoad("""
            FROM test
            | WHERE emp_no > 1
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | KEEP emp_no, language_name
            """));
    }

    public void testLoadForkWithLookupJoin_Works() {
        test().addLanguagesLookup().statement(setUnmappedLoad("""
            FROM test
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | FORK (WHERE emp_no > 1) (WHERE emp_no < 100)
            """));
    }

    public void testLoadMode_AllowsSingleSubqueryInFrom() {
        test().statement(setUnmappedLoad("FROM (FROM test)"));
    }

    public void testLoadMode_AllowsSingleSubqueryInFrom_WithWhere() {
        test().statement(setUnmappedLoad("FROM (FROM test | WHERE emp_no > 1)"));
    }

    public void testLoadMode_AllowsSingleSubqueryInFrom_WithEval() {
        test().statement(setUnmappedLoad("FROM (FROM test | EVAL x = emp_no + 1)"));
    }

    public void testLoadMode_AllowsSingleSubqueryInFrom_WithStats() {
        test().statement(setUnmappedLoad("FROM (FROM test | STATS c = COUNT(*))"));
    }

    public void testLoadMode_AllowsSingleSubqueryInFrom_WithSort() {
        test().statement(setUnmappedLoad("FROM (FROM test | SORT emp_no | LIMIT 10)"));
    }

    // unmapped_fields="load" now supports subqueries (#142033): a main index plus a subquery analyzes successfully.
    public void testLoadModeAllowsMainIndexPlusSubquery() {
        test().addLanguages().statement(setUnmappedLoad("FROM test, (FROM languages | WHERE language_code > 1)"));
    }

    // unmapped_fields="load" now supports subqueries (#142033): two subqueries without a main index analyze successfully.
    public void testLoadModeAllowsTwoSubqueriesWithoutMainIndex() {
        test().statement(setUnmappedLoad("FROM (FROM test),(FROM test)"));
    }

    // unmapped_fields="load" now supports subqueries (#142033): three subqueries analyze successfully.
    public void testLoadModeAllowsThreeSubqueries() {
        test().statement(setUnmappedLoad("FROM (FROM test),(FROM test),(FROM test)"));
    }

    // Nested subqueries and their optional fields are resolved bottom-up.
    public void testLoadModeAllowsNestedSubqueriesAtAnalysis() {
        test().addLanguages()
            .addSampleData()
            .statement(setUnmappedLoad("FROM test, (FROM languages, (FROM sample_data | STATS count(*)) | WHERE language_code > 10)"));
    }

    // unmapped_fields="load" now supports subqueries (#142033): a subquery containing a LOOKUP JOIN analyzes successfully.
    public void testLoadModeAllowsSubqueryWithLookupJoin() {
        test().addLanguagesLookup().statement(setUnmappedLoad("""
            FROM test,
                (FROM test
                | EVAL language_code = languages
                | LOOKUP JOIN languages_lookup ON language_code)
            """));
    }

    public void testLoadModeAllowsSingleSubqueryPlusFork() {
        // A single subquery without a main index is merged into the main query during analysis, so there is no
        // Subquery node and the only previous blocker (FORK + load) is now allowed.
        test().statement(setUnmappedLoad("FROM (FROM test) | FORK (WHERE emp_no > 1) (WHERE emp_no < 100)"));
    }

    public void testLoadModeAllowsMultipleSubqueriesPlusFork() {
        test().statement(setUnmappedLoad("FROM (FROM test),(FROM test) | FORK (WHERE emp_no > 1) (WHERE emp_no < 100)"));
    }

    public void testLoadModeAllowsSubqueryAndFork() {
        var query = setUnmappedLoad("""
            FROM test, (FROM languages | WHERE language_code > 1)
            | FORK (WHERE emp_no > 1) (WHERE emp_no < 100)
            """);
        test().addLanguages().statement(query);
    }

    public void testLoadModeAllowsNonBranchingViewEquivalent() {
        test().statement(setUnmappedLoad("FROM test | WHERE emp_no > 1 | KEEP emp_no, does_not_exist"));
    }

    public void testLoadModeAllowsNonBranchingViewEquivalentWithEval() {
        test().statement(setUnmappedLoad("FROM test | WHERE emp_no > 1 | EVAL x = does_not_exist | KEEP emp_no, x"));
    }

    public void testLoadModeAllowsNonBranchingViewEquivalentWithStats() {
        test().statement(setUnmappedLoad("FROM test | WHERE emp_no > 1 | STATS c = COUNT(*) BY does_not_exist"));
    }

    public void testLoadModeAllowsNonBranchingViewEquivalentWithSort() {
        test().statement(setUnmappedLoad("FROM test | WHERE emp_no > 1 | SORT does_not_exist | KEEP emp_no, does_not_exist"));
    }

    public void testLoadModeAllowsNonBranchingViewEquivalentWithRename() {
        test().statement(setUnmappedLoad("FROM test | RENAME first_name AS fname | KEEP fname, does_not_exist"));
    }

    public void testAllFieldsFillNullFillsLoadInjectedUnmappedColumn() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        var plan = test().statement(setUnmappedLoad("FROM test | FILLNULL DEFAULT ON * | KEEP emp_no, does_not_exist"));
        assertThat(
            "all-fields FILLNULL must fill the load-injected unmapped keyword column [does_not_exist]",
            filledNames(plan),
            hasItem("does_not_exist")
        );
    }

    public void testAllFieldsFillNullWithColistedUnmappedNameResolvesUnderLoad() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        // A name co-listed with `*` is resolved like in any other command, so under unmapped_fields="load" it resolves
        // to the injected column rather than failing - and is covered by the all-fields form.
        var plan = test().statement(setUnmappedLoad("FROM test | FILLNULL DEFAULT ON *, does_not_exist | KEEP emp_no, does_not_exist"));
        assertThat("`*` co-listed with a name is still the all-fields form", fillNull(plan).allColumns(), is(true));
        assertThat("the co-listed load-injected column [does_not_exist] must be filled", filledNames(plan), hasItem("does_not_exist"));
    }

    public void testAllFieldsFillNullWithNonStringValueResolvesUnderLoad() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        for (String value : List.of("0", "true", "1.5", "null", "DEFAULT", "\"x\"")) {
            var plan = test().statement(setUnmappedLoad("FROM test | FILLNULL " + value + " ON * | KEEP emp_no, does_not_exist"));
            assertThat("FILLNULL " + value + " ON * must not leave the plan unresolved", plan.resolved(), is(true));
        }
    }

    public void testFillNullPatternMatchingOnlyAFieldNamedByALaterCommand() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        for (String query : List.of(
            setUnmappedLoad("FROM test | FILLNULL \"x\" ON extra_*, emp* | WHERE extra_name IS NULL"),
            setUnmappedLoadAll("FROM test | FILLNULL \"x\" ON extra_*, other_* | KEEP emp_no, extra_name, other_name")
        )) {
            assertThat(query, filledNames(test().statement(query)), hasItem("extra_name"));
        }
        test().statementError(
            setUnmappedLoad("FROM test | FILLNULL \"x\" ON extra_*, other_* | WHERE extra_name IS NULL"),
            allOf(containsString("Found 1 problem"), containsString("No matches found for pattern [other_*]"))
        );
    }

    public void testFillNullPatternReportsANullifiedColumn() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        LogicalPlan plan = test().statement(setUnmappedNullify("FROM test | FILLNULL \"x\" ON *_name | KEEP first_name, extra_name"));
        assertThat(filledNames(plan), not(hasItem("extra_name")));
        assertThat(unfillableNames(plan), hasItem("extra_name"));
    }

    public void testTargetedFillNullIsUnaffectedByAnUnrelatedLoadInjectedColumn() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        var plan = test().statement(setUnmappedLoad("FROM test | FILLNULL \"x\" ON first_name | KEEP first_name, does_not_exist"));

        assertThat("the analyzed plan must be fully resolved", plan.resolved(), is(true));
        Holder<FillNull> holder = new Holder<>();
        plan.forEachDown(FillNull.class, holder::set);
        assertThat(holder.get(), notNullValue());
        assertThat(holder.get().expressionsResolved(), is(true));
    }

    public void testLoadAllFillNullAllColumnsLeavesTheUnmappedFieldsColumnAloneAfterOutputRewritingCommands() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        for (String pipeline : List.of(
            "FROM test | INLINE STATS c = COUNT(*)",
            "FROM test, (FROM test | STATS c = COUNT(*))",
            "FROM test | WHERE emp_no IN (FROM test | KEEP emp_no)",
            "FROM test | EVAL language_code = languages | LOOKUP JOIN languages_lookup ON language_code"
        )) {
            String query = pipeline + " | FILLNULL DEFAULT ON *";
            LogicalPlan plan = test().addLanguagesLookup().statement(setUnmappedLoadAll(query));
            assertThat(query, unfillableNames(plan), not(hasItem(UnmappedFieldsAttribute.ATTRIBUTE_NAME)));
            assertThat(query, unmappedFieldsColumns(plan), hasSize(1));
        }
    }

    public void testLoadAllFillNullPatternDoesNotMatchAnUnmappedField() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        test().statementError(
            setUnmappedLoadAll("FROM test | FILLNULL \"x\" ON does_not_exist*"),
            containsString("No matches found for pattern [does_not_exist*]")
        );
        test().statementError(
            setUnmappedLoadAll("FROM test | FILLNULL \"x\" ON _unmapped_*"),
            containsString("No matches found for pattern [_unmapped_*]")
        );
    }

    public void testLoadAllFillNullNamingUnmappedFieldsFillsAnOrdinaryUnmappedField() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        for (String target : List.of("`_unmapped_fields`", "*, _unmapped_fields")) {
            LogicalPlan plan = test().statement(setUnmappedLoadAll("FROM test | FILLNULL \"x\" ON " + target));
            assertThat(target, filledNames(plan), hasItem(UnmappedFieldsAttribute.ATTRIBUTE_NAME));
            assertThat(target, unmappedFieldsColumns(plan), empty());
            assertThat(target, columnType(plan, UnmappedFieldsAttribute.ATTRIBUTE_NAME), equalTo(DataType.KEYWORD));
            assertWarnings(DetermineUnmappedFieldsToKeep.UNMAPPED_FIELDS_NAME_TAKEN_WARNING);
        }
    }

    public void testLoadAllAllowsFillNullAllColumnsInASubquery() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        for (String query : List.of(
            "FROM (FROM dated), (FROM plain | FILLNULL \"x\" ON *)",
            "FROM (FROM dated | FILLNULL \"2024-01-01T00:00:00Z\" ON *, id), (FROM plain)",
            "FROM dated, (FROM plain | WHERE id IS NOT NULL | FILLNULL DEFAULT ON *)",
            "FROM dated, (FROM plain, (FROM plain | FILLNULL \"x\" ON *))",
            "FROM dated, (FROM plain | FILLNULL \"x\" ON * | STATS c = COUNT(*) BY id)"
        )) {
            LogicalPlan plan = datedAndPlain().statement(setUnmappedLoadAll(query));
            assertThat(query, filledNames(plan), hasItem("id"));
            assertFalse(query, optimized(plan).anyMatch(FillNull.class::isInstance));
        }
    }

    public void testLoadAllAllowsFillNullAllColumnsInASubqueryNextToAView() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        for (String query : List.of(
            "FROM dated_view, (FROM plain | FILLNULL \"x\" ON *)",
            "FROM dated_view, (FROM dated), (FROM plain | FILLNULL \"x\" ON *)",
            "FROM (FROM dated), (FROM plain | FILLNULL \"x\" ON *), plain_view",
            "FROM dated_view, (FROM dated, (FROM plain | FILLNULL \"x\" ON *))",
            "FROM (FROM dated_view), (FROM plain | FILLNULL \"x\" ON *)",
            "FROM fill_view, (FROM plain | FILLNULL \"x\" ON *)"
        )) {
            LogicalPlan plan = datedAndPlain().addView("dated_view", "FROM dated")
                .addView("plain_view", "FROM plain")
                .addView("fill_view", "FROM dated, (FROM plain | FILLNULL \"y\" ON *)")
                .statement(setUnmappedLoadAll(query));
            assertThat(query, filledNames(plan), hasItem("id"));
            assertFalse(query, optimized(plan).anyMatch(FillNull.class::isInstance));
        }
    }

    public void testLoadAllAllowsFillNullAllColumnsAfterASubqueryNextToAView() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        LogicalPlan plan = datedAndPlain().addView("dated_view", "FROM dated")
            .statement(setUnmappedLoadAll("FROM dated_view, (FROM plain) | FILLNULL \"x\" ON *"));
        assertThat(filledNames(plan), hasItem("id"));
        assertThat(unfillableNames(plan), not(hasItem(UnmappedFieldsAttribute.ATTRIBUTE_NAME)));
    }

    public void testLoadAllAllowsFillNullAllColumnsInsideAView() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        for (String body : List.of("FROM plain | FILLNULL \"x\" ON *", "FROM dated, (FROM plain | FILLNULL \"x\" ON *)")) {
            for (String query : List.of(
                "FROM fill_view",
                "FROM fill_view, (FROM dated)",
                "FROM (FROM dated), (FROM fill_view)",
                "FROM (FROM dated), (FROM fill_view | WHERE id IS NOT NULL)",
                "FROM (FROM dated), (FROM outer_view | WHERE id IS NOT NULL)"
            )) {
                LogicalPlan plan = datedAndPlain().addView("fill_view", body)
                    .addView("outer_view", "FROM fill_view")
                    .statement(setUnmappedLoadAll(query));
                assertThat(body + " / " + query, filledNames(plan), hasItem("id"));
            }
        }
    }

    public void testLoadAllAllowsTargetedFillNullInASubqueryNextToAView() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        LogicalPlan plan = datedAndPlain().addView("dated_view", "FROM dated")
            .statement(setUnmappedLoadAll("FROM dated_view, (FROM plain | FILLNULL \"x\" ON id)"));
        assertThat(filledNames(plan), equalTo(Set.of("id")));
    }

    public void testLoadAllFillNullPatternInASubquerySeesAColumnLoadedByTheUnion() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        LogicalPlan plan = datedAndPlain().statement(setUnmappedLoadAll("FROM (FROM dated), (FROM plain | FILLNULL \"x\" ON @time*)"));
        assertThat(filledNames(plan), equalTo(Set.of("@timestamp")));
        assertFalse(optimized(plan).anyMatch(FillNull.class::isInstance));
    }

    public void testFillNullOnAPartiallyUnmappedFieldLeavesAConsistentPlan() {
        assumeTrue("Requires FILLNULL", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        EsIndex esIndex = partialIndex(Map.of("f", textField("f"), "id", keywordField("id")), Set.of("f"));
        List<String> fills = List.of("FILLNULL DEFAULT ON *", "FILLNULL DEFAULT ON f, id", "FILLNULL DEFAULT ON * | FILLNULL \"x\" ON *");
        List<String> tails = List.of(
            "| KEEP f, i*",
            "| SORT f",
            "| RENAME f AS g",
            "| WHERE f IS NOT NULL",
            "| EVAL g = TO_UPPER(f)",
            "| MV_EXPAND f"
        );
        List<String> loadOnlyTails = List.of("| KEEP f", "| KEEP f, id", "| LIMIT 5 BY f", "| STATS c = COUNT(f)");
        List<String> queries = new ArrayList<>();
        for (String fill : fills) {
            for (String tail : tails) {
                queries.add(setUnmappedLoad("FROM idx* | " + fill + " " + tail));
                queries.add(setUnmappedLoadAll("FROM idx* | " + fill + " " + tail));
            }
            for (String tail : loadOnlyTails) {
                queries.add(setUnmappedLoad("FROM idx* | " + fill + " " + tail));
            }
        }
        for (String query : queries) {
            LogicalPlan plan = analyzer().addIndex(esIndex).statement(query);
            assertThat(query, filledNames(plan), hasItem("f"));
            assertWarnings(nonLoadablePunksWarning(List.of("f")));
        }
    }

    private TestAnalyzer datedAndPlain() {
        EsField timestamp = new EsField("@timestamp", DataType.DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        return analyzer().addIndex(standardIndex("dated", Map.of("id", keywordField("id"), "@timestamp", timestamp)))
            .addIndex(standardIndex("plain", Map.of("id", keywordField("id"))));
    }

    private static EsIndex standardIndex(String name, Map<String, EsField> mapping) {
        return new EsIndex(name, mapping, Map.of(name, new IndexProperties(IndexMode.STANDARD, 0)), Map.of(), Map.of());
    }

    private static FillNull fillNull(LogicalPlan plan) {
        Holder<FillNull> holder = new Holder<>();
        plan.forEachDown(FillNull.class, holder::set);
        assertThat("FILLNULL node should be present in the analyzed plan", holder.get(), notNullValue());
        return holder.get();
    }

    private static Set<String> filledNames(LogicalPlan plan) {
        return new HashSet<>(Expressions.names(fillNull(plan).fillAliases()));
    }

    private static List<String> unfillableNames(LogicalPlan plan) {
        return Expressions.names(fillNull(plan).unfillableTargets());
    }

    private static LogicalPlan optimized(LogicalPlan plan) {
        return new LogicalPlanOptimizer(unboundLogicalOptimizerContext()).optimize(plan);
    }

    private static List<UnmappedFieldsAttribute> unmappedFieldsColumns(LogicalPlan plan) {
        return CollectionUtils.collect(plan.output(), UnmappedFieldsAttribute.class);
    }

    private static DataType columnType(LogicalPlan plan, String name) {
        return EsqlTestUtils.singleValue(plan.output().stream().filter(a -> a.name().equals(name)).toList()).dataType();
    }

    // unmapped_fields="load" now supports branching views/subqueries (#142033): the branching-view equivalent analyzes successfully.
    public void testLoadModeAllowsBranchingViewEquivalent() {
        test().statement(setUnmappedLoad("FROM (FROM test | WHERE emp_no > 1),(FROM test | WHERE emp_no < 100)"));
    }

    // does_not_exist is referenced only in the outer KEEP and is unmapped in every branch, so it is loaded from _source in all branches
    // (#142033); the branching-view equivalent analyzes successfully.
    public void testLoadModeAllowsBranchingViewEquivalentWithUnmappedField() {
        test().statement(
            setUnmappedLoad("FROM (FROM test | WHERE emp_no > 1),(FROM test | WHERE emp_no < 100) | KEEP emp_no, does_not_exist")
        );
    }

    // A reference written inside a view body is not a load candidate: the caller's unmapped_fields setting ends at
    // the view boundary, so it fails resolution exactly as it would without the setting. End-to-end in ViewSettingsIT.
    public void testLoadReferenceInsideViewBodyFailsResolution() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        test().addLanguages()
            .addView("emp_lang_view", "FROM test, (FROM languages | KEEP language_code, does_not_exist)")
            .statementError(setUnmappedLoad("""
                FROM emp_lang_view
                | KEEP emp_no, language_code
                """), allOf(containsString("in view [emp_lang_view]"), containsString("Unknown column [does_not_exist]")));
    }

    // The same boundary under LOAD_ALL, which does not load anything from a view's _source either: a field a view body names fails
    // resolution as without the setting, whether it is read, kept, dropped or renamed.
    public void testLoadAllReferenceInsideViewBodyFailsResolution() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        assumeTrue("Requires OPTIONAL_FIELDS_LOAD_ALL_V2", EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled());
        for (String body : List.of(
            "FROM test | WHERE does_not_exist IS NOT NULL",
            "FROM test | KEEP emp_no, does_not_exist",
            "FROM test | DROP does_not_exist",
            "FROM test | RENAME does_not_exist AS renamed",
            "FROM test | STATS c = COUNT(does_not_exist)"
        )) {
            test().addView("bad_view", body)
                .statementError(
                    setUnmappedLoadAll("FROM bad_view"),
                    allOf(containsString("in view [bad_view]"), containsString("Unknown column [does_not_exist]"))
                );
        }
    }

    public void testNullifyReferenceInsideViewBodyFailsResolution() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        test().addLanguages()
            .addView("emp_lang_view", "FROM test, (FROM languages | KEEP language_code, does_not_exist)")
            .statementError(setUnmappedNullify("""
                FROM emp_lang_view
                | KEEP emp_no, language_code
                """), allOf(containsString("in view [emp_lang_view]"), containsString("Unknown column [does_not_exist]")));
    }

    // The view's own SET unmapped_fields applies to that definition alone. The caller set nothing.
    public void testDropInsideLoadViewDropsTheColumnWhenCallerUsesDefault() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        LogicalPlan plan = test().addView("drop_view", """
            SET unmapped_fields="load";
            FROM test | DROP does_not_exist | KEEP emp_no
            """).statement("FROM drop_view");
        assertThat(plan.resolved(), is(true));
        assertThat(Expressions.names(plan.output()), not(hasItem("does_not_exist")));
    }

    // The view's own SET unmapped_fields=load is what makes field.a load. The caller set nothing, so the flattened-parent
    // rejection has to use the view's mode.
    public void testFlattenedSubfieldInsideLoadViewIsRejectedWhenCallerUsesDefault() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        index1().addView("flat_view", """
            SET unmapped_fields="load";
            FROM test | KEEP field.a
            """)
            .statementError(
                "FROM flat_view",
                containsString(
                    "Loading subfield [field.a] when parent [field] is of flattened field type is not supported with "
                        + "unmapped_fields=\"load\""
                )
            );
    }

    public void testLoadSetInsideViewDefinitionResolvesReferenceInThatBody() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        LogicalPlan plan = test().addView("load_view", """
            SET unmapped_fields="load";
            FROM test | KEEP emp_no, does_not_exist
            """).statement("FROM load_view");
        assertThat(plan.resolved(), is(true));
    }

    // A nested view does not inherit the enclosing view's SET. The reference lives in the nested definition, which
    // did not opt in, so it fails exactly as it would with no setting anywhere.
    public void testLoadSetInsideViewDoesNotResolveReferenceInsideNestedView() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        test().addView("inner_view", "FROM test | KEEP emp_no, does_not_exist")
            .addView("outer_view", """
                SET unmapped_fields="load";
                FROM inner_view
                """)
            .statementError(
                "FROM outer_view",
                allOf(containsString("in view [inner_view]"), containsString("Unknown column [does_not_exist]"))
            );
    }

    // The nested view opted in itself. The enclosing view did not, and does not have to: each definition stands alone.
    public void testLoadSetInsideNestedViewResolvesEvenWhenEnclosingViewDoesNot() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        LogicalPlan plan = test().addView("inner_view", """
            SET unmapped_fields="load";
            FROM test | KEEP emp_no, does_not_exist
            """).addView("outer_view", "FROM inner_view").statement("FROM outer_view");
        assertThat(plan.resolved(), is(true));
    }

    public void testNullifySetInsideViewDefinitionResolvesReferenceInThatBody() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        LogicalPlan plan = test().addView("null_view", """
            SET unmapped_fields="nullify";
            FROM test | KEEP emp_no, does_not_exist
            """).statement("FROM null_view");
        assertThat(plan.resolved(), is(true));
    }

    /**
     * A cast that rewrites a node rebuilds the nodes above it, and the cast above must still use the view's mode. Under load,
     * TO_DEGREES of the partially unmapped [foo] is rejected; the caller's default mode would convert it.
     */
    public void testUnionTypeCastAboveRewrittenNodeInsideLoadViewUsesTheViewsMode() {
        partiallyUnmappedFoo().addView("v", """
            SET unmapped_fields="load";
            FROM idx* | EVAL s = TO_STRING(foo) | EVAL d = TO_DEGREES(foo)
            """).statementError("FROM v", allOf(containsString("line 2:59 (in view [v])"), containsString(AMBIGUOUS_FOO)));
    }

    /**
     * The view's load mode reaches the subquery side of an IN inside the view, even when casts on both sides rebuild the join
     * and the subquery nodes above them.
     */
    public void testUnionTypeCastInInSubqueryInsideLoadViewUsesTheViewsMode() {
        partiallyUnmappedFoo().addView("v", """
            SET unmapped_fields="load";
            FROM idx* | EVAL s = TO_STRING(foo) | WHERE k IN (FROM idx* | EVAL s = TO_STRING(foo) | EVAL d = TO_DEGREES(foo) | KEEP k)
            """).statementError("FROM v", allOf(containsString("line 2:109 (in view [v])"), containsString(AMBIGUOUS_FOO)));
    }

    private static final String AMBIGUOUS_FOO = "Cannot use field [foo] due to ambiguities";

    /**
     * [foo] is long in more indices than the error message lists, keyword in another one and unmapped in the last one: the message
     * still counts the indices it doesn't list.
     */
    public void testPartiallyUnmappedConflictCountsUnlistedIndices() {
        List<FieldCapabilitiesIndexResponse> responses = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            responses.add(fieldCapabilitiesIndexResponse("idx_long" + i, fieldResponseMap(Map.of("foo", "long", "k", "keyword"))));
        }
        responses.add(fieldCapabilitiesIndexResponse("idx_keyword", fieldResponseMap(Map.of("foo", "keyword", "k", "keyword"))));
        responses.add(fieldCapabilitiesIndexResponse("idx_unmapped", fieldResponseMap("k", "keyword")));
        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(responses, List.of());

        analyzer().addIndex("idx*", mergedResolution("idx*", caps, true))
            .statementError(
                setUnmappedLoad("FROM idx* | EVAL x = foo + 1"),
                allOf(containsString(AMBIGUOUS_FOO), containsString("[long] in [idx_long1, idx_long2, idx_long3] and [2] other indices"))
            );
    }

    /** [foo] is double in idx1, long in idx2 and unmapped in idx3; [k] is keyword everywhere. */
    private TestAnalyzer partiallyUnmappedFoo() {
        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("idx1", fieldResponseMap(Map.of("foo", "double", "k", "keyword"))),
                fieldCapabilitiesIndexResponse("idx2", fieldResponseMap(Map.of("foo", "long", "k", "keyword"))),
                fieldCapabilitiesIndexResponse("idx3", fieldResponseMap("k", "keyword"))
            ),
            List.of()
        );
        return analyzer().addIndex("idx*", mergedResolution("idx*", caps, true));
    }

    /**
     * A caller SET keeps the view as its own branch. A bare time-series aggregation in that view only gets its implicit
     * {@code _timeseries} column after the branch's columns are determined, and the view must still return it, in the same
     * position as the view queried without SET, or its body run directly.
     */
    public void testCallerSetUnmappedKeepsImplicitTimeSeriesColumnOfView() {
        String body = "TS k8s | STATS rate = rate(network.total_bytes_in) BY tbucket = TBUCKET(1 hour)";
        List<String> expected = List.of("rate", "_timeseries", "tbucket");
        assertThat(outputNames(analyzer().addK8s().statement(body)), equalTo(expected));
        assertThat(outputNames(analyzer().addK8s().addView("v", body).statement("FROM v")), equalTo(expected));
        for (Function<String, String> set : List.<Function<String, String>>of(
            AnalyzerUnmappedTestBase::setUnmappedNullify,
            AnalyzerUnmappedTestBase::setUnmappedLoad,
            AnalyzerUnmappedTestBase::setUnmappedLoadAll
        )) {
            assertThat(outputNames(analyzer().addK8s().addView("v", body).statement(set.apply("FROM v"))), equalTo(expected));
        }
    }

    private static List<String> outputNames(LogicalPlan plan) {
        return plan.output().stream().map(Attribute::name).toList();
    }

    /**
     * The caller's setting answers a reference the view does not output with a null column at the view's output. The view
     * body is analysed without the setting, so its projections are plain {@link Project}s; surfacing the null column must
     * not reach into them, which would e.g. replace a RENAME's alias with a reference nothing produces, or let a field the
     * body hides back into the view's output.
     */
    public void testNullFillAtViewOutputLeavesViewBodyProjectionsAlone() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        for (String body : List.of(
            "FROM test | RENAME emp_no AS id",
            "FROM test | RENAME emp_no AS id, first_name AS name",
            "FROM test | KEEP emp_no",
            "FROM test | DROP emp_no"
        )) {
            for (Function<String, String> set : List.<Function<String, String>>of(
                AnalyzerUnmappedTestBase::setUnmappedNullify,
                AnalyzerUnmappedTestBase::setUnmappedLoad
            )) {
                assertNullFillAtViewOutput(test().addView("v", body), set, body);
            }
        }
    }

    /**
     * A view that SETs the mode itself analyses its RENAME under that mode, and the caller's own setting, whether the same or
     * the other mode, still only null-fills at the view's output.
     */
    public void testNullFillAtOutputOfViewWithOwnSetEndingInRename() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        for (String viewMode : List.of("nullify", "load")) {
            String body = "SET unmapped_fields=\"" + viewMode + "\";\nFROM test | RENAME emp_no AS id";
            assertNullFillAtViewOutput(test().addView("v", body), AnalyzerUnmappedTestBase::setUnmappedNullify, body);
            assertNullFillAtViewOutput(test().addView("v", body), AnalyzerUnmappedTestBase::setUnmappedLoad, body);
            // The view's own mode lets does_not_exist through its RENAME, so a loading caller is told the boundary null-filled it.
            assertWarnings(
                "SET unmapped_fields does not affect the contents of a view, so this field is null in its rows; to load it, "
                    + "the view definition must reference it under SET unmapped_fields=\"load\": [does_not_exist] in view [v]"
            );
        }
    }

    /**
     * A view's own SET stops at a nested view without one, so the enclosing view's reference is null-filled at the nested
     * view's output. That nested body is analysed with the default, so its RENAME is a plain {@link Project} that the
     * enclosing view's fill must not reach into, whether or not the caller SETs a mode too.
     */
    public void testNullFillAtNestedViewOutputLeavesItsRenameAlone() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        for (String viewMode : List.of("nullify", "load")) {
            TestAnalyzer analyzer = test().addView("inner_view", "FROM test | RENAME emp_no AS id")
                .addView("outer_view", "SET unmapped_fields=\"" + viewMode + "\";\nFROM inner_view | EVAL x = does_not_exist");
            List<String> expected = new ArrayList<>(Expressions.names(analyzer.statement("FROM inner_view").output()));
            expected.addAll(List.of("does_not_exist", "x"));
            for (Function<String, String> set : List.<Function<String, String>>of(
                Function.identity(),
                AnalyzerUnmappedTestBase::setUnmappedNullify,
                AnalyzerUnmappedTestBase::setUnmappedLoad
            )) {
                LogicalPlan plan = analyzer.statement(set.apply("FROM outer_view"));
                assertThat(viewMode, Expressions.names(plan.output()), equalTo(expected));
                new LogicalPlanOptimizer(unboundLogicalOptimizerContext()).optimize(plan);

                plan = analyzer.statement(set.apply("FROM outer_view | KEEP id, does_not_exist, x"));
                assertThat(viewMode, Expressions.names(plan.output()), equalTo(List.of("id", "does_not_exist", "x")));
                new LogicalPlanOptimizer(unboundLogicalOptimizerContext()).optimize(plan);
            }
        }
    }

    /**
     * Asserts that the caller's {@code set} null-fills {@code does_not_exist} at view {@code v}'s output, adding only that column
     * to the view's output, and that the plan survives the logical optimizer's verification.
     */
    private static void assertNullFillAtViewOutput(TestAnalyzer analyzer, Function<String, String> set, String body) {
        List<String> viewOutput = Expressions.names(analyzer.statement("FROM v").output());

        LogicalPlan plan = analyzer.statement(set.apply("FROM v | KEEP does_not_exist"));
        assertThat(body, Expressions.names(plan.output()), equalTo(List.of("does_not_exist")));
        new LogicalPlanOptimizer(unboundLogicalOptimizerContext()).optimize(plan);

        plan = analyzer.statement(set.apply("FROM v | EVAL x = does_not_exist"));
        List<String> expected = new ArrayList<>(viewOutput);
        expected.addAll(List.of("does_not_exist", "x"));
        assertThat(body, Expressions.names(plan.output()), equalTo(expected));
        new LogicalPlanOptimizer(unboundLogicalOptimizerContext()).optimize(plan);
    }

    public void testLoadModeDisallowsCrossBranchTypeConflict() {
        test().addLanguages().statementError(setUnmappedLoad("""
            FROM languages,
                (FROM test | KEEP emp_no, language_code)
            | EVAL x = language_code + 1
            | KEEP language_code, x
            """), containsString("Column [language_code] has conflicting data types in subqueries: [integer, keyword]"));
    }

    public void testLoadModeAllowsCrossBranchTypeConflictWhenOnlyKept() {
        test().addLanguages().statement(setUnmappedLoad("""
            FROM languages,
                (FROM test | KEEP emp_no, language_code)
            | KEEP language_code
            """));
    }

    // Regression: RENAME of a cross-branch union-typed column above a multi-source FROM used to crash with a 500
    // (UnresolvedException "Invalid call to dataType on an unresolved object") in ResolveUnionTypesInUnionAll, because the
    // not-yet-resolved RENAME alias yielded an UnresolvedAttribute whose dataType() was queried during the type cascade. It must
    // instead surface the same clean cross-branch conflict verification error as other references to the unsupported union column.
    public void testLoadModeCrossBranchTypeConflictRenameFailsCleanly() {
        test().addLanguages().statementError(setUnmappedLoad("""
            FROM languages,
                (FROM test | KEEP emp_no, language_code)
            | RENAME language_code AS lc
            """), containsString("Column [language_code] has conflicting data types in subqueries: [integer, keyword]"));
    }

    // Same regression as above but the renamed conflicting column is also consumed by a downstream SORT: the first cascade pass sees a
    // resolved RENAME alias and retargets the OrderBy, then a later pass leaves the alias unresolved (unsupported child). It must still
    // fail cleanly with the cross-branch conflict error rather than crash in ResolveUnionTypesInUnionAll.
    public void testLoadModeCrossBranchTypeConflictRenameThenSortFailsCleanly() {
        test().addLanguages().statementError(setUnmappedLoad("""
            FROM languages,
                (FROM test | KEEP emp_no, language_code)
            | RENAME language_code AS lc
            | SORT lc
            """), containsString("Column [language_code] has conflicting data types in subqueries: [integer, keyword]"));
    }

    // Regression: to_string() (a convert function) over a field that is BOTH partially unmapped within a branch (multi-typed
    // {float, keyword} in the merged languages_mixed_numerics+partial_message_types_lookup relation) AND union-typed across the
    // UnionAll branches under load used to fail analysis with "Unknown column [$$language_code_float$converted_to$keyword]".
    public void testLoadModeToStringOverCrossBranchMultiTypeUnionField() {
        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("languages_mixed_numerics", fieldResponseMap("language_code_float", "float")),
                fieldCapabilitiesIndexResponse("partial_message_types_lookup", fieldResponseMap("message_type", "keyword"))
            ),
            List.of()
        );
        TestAnalyzer a = analyzer();
        a.addIndex(
            "languages_mixed_numerics,partial_message_types_lookup",
            mergedResolution("languages_mixed_numerics,partial_message_types_lookup", caps, true)
        );
        a.addIndex("clientips", "mapping-clientips.json");
        a.statement(setUnmappedLoad("""
            FROM languages_mixed_numerics, partial_message_types_lookup, (FROM clientips)
            | EVAL x = to_string(language_code_float)
            """));
    }

    public void testLoadModeToStringOverMultiTypeUnionFieldInSubqueryBranch() {
        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("languages_mixed_numerics", fieldResponseMap("language_code_float", "float")),
                fieldCapabilitiesIndexResponse("partial_message_types_lookup", fieldResponseMap("message_type", "keyword"))
            ),
            List.of()
        );
        TestAnalyzer a = analyzer();
        a.addIndex("clientips", "mapping-clientips.json");
        a.addIndex(
            "languages_mixed_numerics,partial_message_types_lookup",
            mergedResolution("languages_mixed_numerics,partial_message_types_lookup", caps, true)
        );
        a.statement(setUnmappedLoad("""
            FROM clientips, (FROM languages_mixed_numerics, partial_message_types_lookup)
            | EVAL x = to_string(language_code_float)
            """));
    }

    public void testLoadModeCrossBranchTextPunkResolvesToTextNotUnsupported() {
        // foo is TEXT (no KEYWORD->TEXT converter) in text_idx and unmapped in unmapped_idx -> two-legged PUNK in the merged branch.
        FieldCapabilitiesResponse mergedCaps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("text_idx", fieldResponseMap(Map.of("foo", "text", "id", "long"))),
                fieldCapabilitiesIndexResponse("unmapped_idx", fieldResponseMap(Map.of("id", "long")))
            ),
            List.of()
        );
        FieldCapabilitiesResponse subCaps = new FieldCapabilitiesResponse(
            List.of(fieldCapabilitiesIndexResponse("kw_idx", fieldResponseMap(Map.of("id", "long")))),
            List.of()
        );
        TestAnalyzer a = analyzer();
        a.addIndex("text_idx,unmapped_idx", mergedResolution("text_idx,unmapped_idx", mergedCaps, true));
        a.addIndex("kw_idx", mergedResolution("kw_idx", subCaps, true));

        var plan = a.statement(setUnmappedLoad("FROM text_idx, unmapped_idx, (FROM kw_idx) | SORT id | LIMIT 3"));

        Attribute foo = plan.output().stream().filter(at -> at.name().equals("foo")).findFirst().orElseThrow();
        assertThat(foo.dataType(), equalTo(DataType.TEXT));
        // No column, at the top output or in any UnionAll, may surface as UNSUPPORTED.
        plan.output()
            .forEach(at -> assertThat(at.name() + " should not be UNSUPPORTED", at.dataType(), not(equalTo(DataType.UNSUPPORTED))));
        plan.forEachDown(
            org.elasticsearch.xpack.esql.plan.logical.UnionAll.class,
            ua -> ua.output()
                .forEach(at -> assertThat(at.name() + " should not be UNSUPPORTED", at.dataType(), not(equalTo(DataType.UNSUPPORTED))))
        );
        assertWarnings(nonLoadablePunksWarning(List.of("foo")));
    }

    public void testLoadModeCrossBranchSmallNumericPunkResolvesToWidenedNotUnsupported() {
        FieldCapabilitiesResponse mergedCaps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("float_idx", fieldResponseMap(Map.of("foo", "float", "id", "long"))),
                fieldCapabilitiesIndexResponse("unmapped_idx", fieldResponseMap(Map.of("id", "long")))
            ),
            List.of()
        );
        FieldCapabilitiesResponse subCaps = new FieldCapabilitiesResponse(
            List.of(fieldCapabilitiesIndexResponse("kw_idx", fieldResponseMap(Map.of("id", "long")))),
            List.of()
        );
        TestAnalyzer a = analyzer();
        a.addIndex("float_idx,unmapped_idx", mergedResolution("float_idx,unmapped_idx", mergedCaps, true));
        a.addIndex("kw_idx", mergedResolution("kw_idx", subCaps, true));

        var plan = a.statement(setUnmappedLoad("FROM float_idx, unmapped_idx, (FROM kw_idx) | SORT id | LIMIT 3"));

        Attribute foo = plan.output().stream().filter(at -> at.name().equals("foo")).findFirst().orElseThrow();
        assertThat(foo.dataType(), equalTo(DataType.DOUBLE));
        plan.output()
            .forEach(at -> assertThat(at.name() + " should not be UNSUPPORTED", at.dataType(), not(equalTo(DataType.UNSUPPORTED))));
    }

    public void testSingleTypeLongUnmappedAutoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap("message", "long")),
                fieldCapabilitiesIndexResponse("bar", Map.of())
            ),
            List.of()
        );
        var resolutions = indexResolutions(mergedResolution("foo,bar", caps, true));
        // This test targets the new LOAD auto-cast behavior only; mixed-cluster behavior is covered in #151863.
        // Use a version that supports the compact path for now, then switch to the dedicated gate introduced there.
        TestAnalyzer ta = analyzer().minimumTransportVersion(CompactMultiTypeEsField.CompactMultiTypeEsField);
        for (var entry : resolutions.entrySet()) {
            ta.addIndex(entry.getKey().indexPattern(), entry.getValue());
        }
        for (String suffix : TYPE_CONFLICT_QUERY_SUFFIXES) {
            var plan = ta.statement(setUnmappedLoad("FROM foo, bar " + suffix));
            assertTwoLeggedPunkResolution(plan, "message", DataType.LONG);
        }
    }

    /**
     * A base only converts strings. On a field that is a long in one index and unmapped in another, which is loaded as a keyword where
     * unmapped, it used to be dropped silently by {@code TO_LONG}, and failed with an internal error in {@code TO_INTEGER}.
     */
    public void testBaseConversionOnPartiallyMappedLongFails() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap("message", "long")),
                fieldCapabilitiesIndexResponse("bar", Map.of())
            ),
            List.of()
        );
        var resolutions = indexResolutions(mergedResolution("foo,bar", caps, true));
        TestAnalyzer ta = analyzer().minimumTransportVersion(CompactMultiTypeEsField.CompactMultiTypeEsField);
        for (var entry : resolutions.entrySet()) {
            ta.addIndex(entry.getKey().indexPattern(), entry.getValue());
        }
        for (String function : List.of("TO_LONG", "TO_INTEGER")) {
            String conversion = function + "(message, 16)";
            String statement = setUnmappedLoad("FROM foo, bar | EVAL x = " + conversion);
            var e = expectThrows(VerificationException.class, () -> ta.statement(statement));
            assertThat(
                e.getMessage(),
                containsString("Mapped types [long] of partially unmapped field [message] cannot be accepted in [" + conversion + "]")
            );
        }
    }

    public void testTypeConflictLongKeywordUnmappedNoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("test1", fieldResponseMap("message", "long")),
                fieldCapabilitiesIndexResponse("test2", fieldResponseMap("message", "keyword")),
                fieldCapabilitiesIndexResponse("test3", Map.of())
            ),
            List.of()
        );
        var resolutions = indexResolutions(mergedResolution("test1,test2,test3", caps, true));
        for (String suffix : TYPE_CONFLICT_QUERY_SUFFIXES) {
            typeConflictVerificationFailure(setUnmappedLoad("FROM test1, test2, test3 " + suffix), resolutions);
        }
    }

    public void testTypeConflictLongIntUnmappedNoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap("message", "long")),
                fieldCapabilitiesIndexResponse("bar", fieldResponseMap("message", "integer")),
                fieldCapabilitiesIndexResponse("baz", Map.of())
            ),
            List.of()
        );
        var resolutions = indexResolutions(mergedResolution("foo,bar,baz", caps, true));
        for (String suffix : TYPE_CONFLICT_QUERY_SUFFIXES) {
            typeConflictVerificationFailure(setUnmappedLoad("FROM foo, bar, baz " + suffix), resolutions);
        }
    }

    public void testSameMappingHashNotPartiallyUnmapped() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap("message", "long")),
                fieldCapabilitiesIndexResponse("bar", fieldResponseMap("message", "long"))
            ),
            List.of()
        );
        var resolutions = indexResolutions(mergedResolution("foo,bar", caps, true));
        TestAnalyzer ta = analyzer();
        for (var entry : resolutions.entrySet()) {
            ta.addIndex(entry.getKey().indexPattern(), entry.getValue());
        }
        var plan = ta.statement(setUnmappedLoad("FROM foo, bar | EVAL x = message + 1"));
        var limit = as(plan, Limit.class);
        var eval = as(limit.child(), org.elasticsearch.xpack.esql.plan.logical.Eval.class);
        var attr = eval.output().stream().filter(a -> a.name().equals("message")).findFirst().orElseThrow();
        assertThat(attr.dataType(), is(DataType.LONG));
    }

    public void testSameMappingHashWithUnmappedIndexAutoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap("message", "long")),
                fieldCapabilitiesIndexResponse("bar", fieldResponseMap("message", "long")),
                fieldCapabilitiesIndexResponse("baz", Map.of())
            ),
            List.of()
        );
        var resolutions = indexResolutions(mergedResolution("foo,bar,baz", caps, true));
        // See testSingleTypeLongUnmappedAutoCast for why this currently pins the compact-path transport version.
        TestAnalyzer ta = analyzer().minimumTransportVersion(CompactMultiTypeEsField.CompactMultiTypeEsField);
        for (var entry : resolutions.entrySet()) {
            ta.addIndex(entry.getKey().indexPattern(), entry.getValue());
        }
        var plan = ta.statement(setUnmappedLoad("FROM foo, bar, baz | SORT message"));
        assertTwoLeggedPunkResolution(plan, "message", DataType.LONG);
    }

    private static final String UNMAPPED_TIMESTAMP_SUFFIX = UnresolvedTimestamp.UNRESOLVED_SUFFIX + Verifier.UNMAPPED_TIMESTAMP_SUFFIX;

    public void testTbucketWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | STATS c = COUNT(*) BY tbucket(1 hour)", "[tbucket(1 hour)] ");
    }

    public void testTrangeWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | WHERE trange(1 hour)", "[trange(1 hour)] ");
    }

    public void testTbucketAndTrangeWithUnmappedTimestamp() {
        unmappedTimestampFailure(
            "FROM test | WHERE trange(1 hour) | STATS c = COUNT(*) BY tbucket(1 hour)",
            "[tbucket(1 hour)] ",
            "[trange(1 hour)] "
        );
    }

    public void testRateWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | STATS rate(salary)", "[rate(salary)] ");
    }

    public void testIrateWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | STATS irate(salary)", "[irate(salary)] ");
    }

    public void testDeltaWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | STATS delta(salary)", "[delta(salary)] ");
    }

    public void testIdeltaWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | STATS idelta(salary)", "[idelta(salary)] ");
    }

    public void testIncreaseWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | STATS increase(salary)", "[increase(salary)] ");
    }

    public void testDerivWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | STATS deriv(salary)", "[deriv(salary)] ");
    }

    public void testFirstOverTimeWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | STATS first_over_time(salary)", "[first_over_time(salary)] ");
    }

    public void testLastOverTimeWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | STATS last_over_time(salary)", "[last_over_time(salary)] ");
    }

    public void testRateAndTbucketWithUnmappedTimestamp() {
        unmappedTimestampFailure("FROM test | STATS rate(salary) BY tbucket(1 hour)", "[rate(salary)] ", "[tbucket(1 hour)] ");
    }

    public void testTbucketWithUnmappedTimestampAfterWhere() {
        unmappedTimestampFailure("FROM test | WHERE emp_no > 10 | STATS c = COUNT(*) BY tbucket(1 hour)", "[tbucket(1 hour)] ");
    }

    public void testTbucketWithUnmappedTimestampAfterEval() {
        unmappedTimestampFailure("FROM test | EVAL x = salary + 1 | STATS c = COUNT(*) BY tbucket(1 hour)", "[tbucket(1 hour)] ");
    }

    public void testTbucketWithUnmappedTimestampMultipleGroupings() {
        unmappedTimestampFailure("FROM test | STATS c = COUNT(*) BY tbucket(1 hour), emp_no", "[tbucket(1 hour)] ");
    }

    public void testTbucketWithUnmappedTimestampAfterRename() {
        unmappedTimestampFailure("FROM test | RENAME emp_no AS e | STATS c = COUNT(*) BY tbucket(1 hour)", "[tbucket(1 hour)] ");
    }

    public void testTbucketWithUnmappedTimestampAfterDrop() {
        unmappedTimestampFailure("FROM test | DROP emp_no | STATS c = COUNT(*) BY tbucket(1 hour)", "[tbucket(1 hour)] ");
    }

    public void testTrangeWithUnmappedTimestampCompoundWhere() {
        unmappedTimestampFailure("FROM test | WHERE trange(1 hour) AND emp_no > 10", "[trange(1 hour)] ");
    }

    public void testTrangeWithUnmappedTimestampAfterEval() {
        unmappedTimestampFailure("FROM test | EVAL x = salary + 1 | WHERE trange(1 hour)", "[trange(1 hour)] ");
    }

    public void testTbucketWithUnmappedTimestampInInlineStats() {
        unmappedTimestampFailure("FROM test | INLINE STATS c = COUNT(*) BY tbucket(1 hour)", "[tbucket(1 hour)] ");
    }

    public void testTbucketWithUnmappedTimestampWithFork() {
        var query = "FROM test | FORK (STATS c = COUNT(*) BY tbucket(1 hour)) (STATS d = COUNT(*) BY emp_no)";
        for (var statement : List.of(setUnmappedNullify(query), setUnmappedLoad(query))) {
            test().statementError(statement, containsString("[tbucket(1 hour)] "));
        }
    }

    /**
     * Verify that partially-mapped fields of ALL non-keyword types are NOT converted to
     * {@link PotentiallyUnmappedKeywordEsField}, but are instead marked as potentially unmapped via {@link InvalidMappedField}.
     * This iterates over all {@link DataType} values that can appear as ES mapped field types.
     */
    public void testPartiallyMappedNonKeywordFieldsMarkedAsPotentiallyUnmapped() {
        // Types that cannot appear as regular ES mapped fields in an EsIndex mapping
        Set<DataType> excludedTypes = Set.of(
            DataType.KEYWORD,           // this is the type we DO convert — not a negative test case
            DataType.NULL,              // not a real mapped field type
            DataType.UNSUPPORTED,       // not a real mapped field type
            DataType.DOC_DATA_TYPE,     // internal _doc type
            DataType.TSID_DATA_TYPE,    // internal _tsid type
            DataType.TIME_SERIES_METADATA_DATA_TYPE, // internal _timeseries type
            DataType.NESTED,            // internal type of the parent of a nested object, which has no value
            DataType.SOURCE,            // internal _source type
            DataType.DATE_PERIOD,       // ESQL-internal, not an ES mapping type
            DataType.TIME_DURATION,     // ESQL-internal, not an ES mapping type
            DataType.OBJECT,            // not a leaf field type
            DataType.GEOHASH,           // ESQL-internal grid type, not a real ES mapped field type
            DataType.GEOTILE,           // ESQL-internal grid type, not a real ES mapped field type
            DataType.GEOHEX             // ESQL-internal grid type, not a real ES mapped field type
        );

        Set<DataType> noConverterTypes = new HashSet<>();
        for (DataType dataType : DataType.values()) {
            if (excludedTypes.contains(dataType)) {
                continue;
            }
            // Build a minimal mapping: one keyword field (emp_no stand-in for SORT) and one field of the type under test,
            // wrapped as a single-type PUNK (as IndexResolver would do in production).
            Map<String, EsField> mapping = Map.of(
                "sort_field",
                new EsField("sort_field", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
                "test_field",
                new PotentiallyUnmappedSingleTypeEsField(
                    new EsField("test_field", dataType.widenSmallNumeric(), Map.of(), true, EsField.TimeSeriesFieldType.NONE),
                    Set.of("test1")
                )
            );

            var plan = analyzer().addIndex(
                new EsIndex(
                    "test*",
                    mapping,
                    Map.of("test1", new IndexProperties(IndexMode.STANDARD, 0), "test2", new IndexProperties(IndexMode.STANDARD, 0)),
                    Map.of(),
                    Map.of()
                )
            ).statement(setUnmappedLoad("""
                FROM test*
                | SORT sort_field
                """));

            var limit = as(plan, Limit.class);
            var order = as(limit.child(), OrderBy.class);
            var relation = as(order.child(), EsRelation.class);

            var testFieldAttr = relation.output().stream().filter(a -> a.name().equals("test_field")).findFirst().orElseThrow();
            var fieldAttr = as(testFieldAttr, FieldAttribute.class);
            assertThat(
                "Partially-mapped " + dataType + " field should not be converted to PotentiallyUnmappedKeywordEsField",
                fieldAttr.field(),
                not(instanceOf(PotentiallyUnmappedKeywordEsField.class))
            );
            assertThat(
                "Partially-mapped " + dataType + " field should be reverted to a regular field with its original type",
                fieldAttr.dataType(),
                is(dataType.widenSmallNumeric())
            );
            if (supportsKeywordConversionUnderLoad(dataType.widenSmallNumeric())) {
                assertThat(
                    "Partially-mapped " + dataType + " field with KEYWORD converter should be re-written as UnionTypeEsField",
                    fieldAttr.field(),
                    instanceOf(UnionTypeEsField.class)
                );
            } else {
                noConverterTypes.add(dataType);
                assertThat(
                    "Partially-mapped " + dataType + " field with no KEYWORD converter should remain a regular EsField",
                    fieldAttr.field().getClass(),
                    is(EsField.class)
                );
            }
        }
        assertThat(noConverterTypes, equalTo(NO_IMPLICIT_KEYWORD_CONVERTER_PUNK_TYPES));
        // Every surviving single-type PUNK falls back to null where unmapped, so all of them warn. The warning does not name the type, so
        // the identical warnings from each query collapse into one.
        assertWarnings(nonLoadablePunksWarning(List.of("test_field")));
    }

    private static boolean supportsKeywordConversionUnderLoad(DataType mappedType) {
        if (mappedType == DataType.DENSE_VECTOR) {
            // #152184: implicit KEYWORD->DENSE_VECTOR is unsafe because source-backed unmapped vectors load as numeric arrays.
            return false;
        }
        var converterFactory = EsqlDataTypeConverter.converterFunctionFactory(mappedType);
        if (converterFactory == null) {
            return false;
        }
        var keywordField = new FieldAttribute(
            Source.EMPTY,
            "dummy",
            new EsField("dummy", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        AbstractConvertFunction converter = converterFactory.apply(Source.EMPTY, keywordField, EsqlTestUtils.TEST_CFG);
        return converter.supportedTypes().contains(DataType.KEYWORD);
    }

    /**
     * Regression test for #151525: {@link IndexResolver#wrapPartiallyUnmappedField} must preserve
     * the original type name for small numeric fields (short, byte, float, half_float, scaled_float).
     * The physical layer looks up conversion expressions by the shard-reported type (e.g. "short"),
     * so the type stored in the {@link PotentiallyUnmappedSingleTypeEsField} must match, not the widened type.
     */
    public void testWrapPartiallyUnmappedFieldPreservesSmallNumericTypes() {
        Set<String> mappedIndices = Set.of("idx_mapped");
        for (DataType smallNumeric : List.of(DataType.SHORT, DataType.BYTE, DataType.FLOAT, DataType.HALF_FLOAT, DataType.SCALED_FLOAT)) {
            EsField field = new EsField("f", smallNumeric, emptyMap(), true, EsField.TimeSeriesFieldType.NONE);
            var wrapped = (PotentiallyUnmappedSingleTypeEsField) IndexResolver.wrapPartiallyUnmappedField(field, "f", "f", mappedIndices);
            assertThat(
                "Partially-unmapped " + smallNumeric + " field should be stored under its original (non-widened) type name",
                wrapped.getTypesToIndices(),
                equalTo(Map.of(smallNumeric.typeName(), mappedIndices))
            );
            assertThat("The original mapped field should be preserved verbatim for null-fallback", wrapped.mappedField(), equalTo(field));
        }
    }

    public void testTbucketWithUnmappedTimestampWithLookupJoin() {
        var query = """
            FROM test
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | STATS c = COUNT(*) BY tbucket(1 hour)
            """;
        for (var statement : List.of(setUnmappedNullify(query), setUnmappedLoad(query))) {
            test().addLanguagesLookup()
                .statementError(
                    statement,
                    allOf(
                        containsString("Found 1 problem"),
                        containsString(
                            "line 4:25: [tbucket(1 hour)] requires the [@timestamp] "
                                + "field, which was either not present in the source index, "
                                + "or has been dropped or renamed; the [unmapped_fields] "
                                + "setting does not apply to the implicit @timestamp reference"
                        )
                    )
                );
        }
    }

    public void testTbucketWithTimestampPresent() {
        var query = "FROM sample_data | STATS c = COUNT(*) BY tbucket(1 hour)";
        for (var statement : List.of(setUnmappedNullify(query), setUnmappedLoad(query))) {
            var plan = analyzer().addSampleData().statement(statement);
            var limit = as(plan, Limit.class);
            var aggregate = as(limit.child(), Aggregate.class);
            var relation = as(aggregate.child(), EsRelation.class);
            assertThat(relation.indexPattern(), is("sample_data"));
            assertTimestampInOutput(relation);
        }
    }

    public void testTrangeWithTimestampPresent() {
        var query = "FROM sample_data | WHERE trange(1 hour)";
        for (var statement : List.of(setUnmappedNullify(query), setUnmappedLoad(query))) {
            var plan = analyzer().addSampleData().statement(statement);
            var limit = as(plan, Limit.class);
            var filter = as(limit.child(), Filter.class);
            var relation = as(filter.child(), EsRelation.class);
            assertThat(relation.indexPattern(), is("sample_data"));
            assertTimestampInOutput(relation);
        }
    }

    public void testTbucketTimestampPresentButDroppedNullify() {
        analyzer().addSampleData()
            .statementError(
                setUnmappedNullify("FROM sample_data | DROP @timestamp | STATS c = COUNT(*) BY tbucket(1 hour)"),
                allOf(containsString(UnresolvedTimestamp.UNRESOLVED_SUFFIX), not(containsString(Verifier.UNMAPPED_TIMESTAMP_SUFFIX)))
            );
    }

    public void testTbucketTimestampPresentButRenamedNullify() {
        analyzer().addSampleData()
            .statementError(
                setUnmappedNullify("FROM sample_data | RENAME @timestamp AS ts | STATS c = COUNT(*) BY tbucket(1 hour)"),
                allOf(containsString(UnresolvedTimestamp.UNRESOLVED_SUFFIX), not(containsString(Verifier.UNMAPPED_TIMESTAMP_SUFFIX)))
            );
    }

    private static void assertTimestampInOutput(EsRelation relation) {
        assertTrue(
            "@timestamp field should be present in the EsRelation output",
            relation.output().stream().anyMatch(a -> MetadataAttribute.TIMESTAMP_FIELD.equals(a.name()))
        );
    }

    private void unmappedTimestampFailure(String query, String... failures) {
        for (var statement : List.of(setUnmappedNullify(query), setUnmappedLoad(query))) {
            test().statementError(
                statement,
                allOf(() -> Iterators.map(Iterators.forArray(failures), s -> containsString(s + UNMAPPED_TIMESTAMP_SUFFIX)))
            );
        }
    }

    /**
     * Verify that referencing a sub-field of a flattened field (e.g. "foo.bar" when "foo" is flattened) is rejected
     */
    public void testFlattenedSubFieldRejectionWithSimpleCases() {
        assertUnmappedLoadError(index1(), "FROM test | KEEP field.a", unmappedLoadAndFlattenedSubfieldHelper("field.a", "field"));
        assertUnmappedLoadError(
            index1(),
            "FROM test | STATS x = SAMPLE(field.a, 1)",
            unmappedLoadAndFlattenedSubfieldHelper("field.a", "field")
        );
        assertUnmappedLoadError(
            index1(),
            "FROM test | EVAL x = TO_STRING(field.a)",
            unmappedLoadAndFlattenedSubfieldHelper("field.a", "field")
        );
        assertUnmappedLoadError(index1(), "FROM test | KEEP field.a.b", unmappedLoadAndFlattenedSubfieldHelper("field.a.b", "field"));
        assertUnmappedLoadError(index1(), "FROM test | KEEP field.a.b.c", unmappedLoadAndFlattenedSubfieldHelper("field.a.b.c", "field"));
        assertUnmappedLoadError(index1(), "FROM test | SORT field.x, field.z", unmappedLoadAndFlattenedSubfieldHelper("field.x", "field"));
        assertUnmappedLoadError(
            index1(),
            "FROM test | SORT field.x | KEEP field.z",
            unmappedLoadAndFlattenedSubfieldHelper("field.x", "field", "field.z", "field")
        );
        assertUnmappedLoadError(index1(), "FROM test | KEEP field | KEEP field.a", containsString("Unknown column [field.a]"));
        assertUnmappedLoadError(
            index1(),
            "FROM test | KEEP field | WHERE field.sub.subfield == \"x\"",
            containsString("Unknown column [field.sub.subfield]")
        );
        assertUnmappedLoadError(
            index1(),
            "FROM test | KEEP field | WHERE field.a.b == \"x\" | KEEP field.a",
            containsString("Unknown column [field.a.b], did you mean [field]?")
        );
    }

    /**
     * Verify that referencing a sub-field of a flattened field is rejected in a FORK
     */
    public void testFlattenedSubFieldRejectionWithFork() {
        assertUnmappedLoadError(
            index1(),
            """
                FROM test
                | eval aaa = field.aaa
                | FORK (eval x = resource.attributes.host.name) (eval y = attributes.xxx) (eval z = field.bbb)
                """,
            allOf(
                containsString("Found 6 problems"),
                // field.aaa (before the FORK) and field.bbb (in one branch, loaded into all under load) each fail flattened-subfield
                // loading once per branch - 3 times each.
                containsString(
                    "line 2:14: Loading subfield [field.aaa] when parent [field] is of flattened field type is not supported with "
                        + "unmapped_fields=\"load\""
                ),
                containsString(
                    "line 3:85: Loading subfield [field.bbb] when parent [field] is of flattened field type is not supported with "
                        + "unmapped_fields=\"load\""
                )
            )
        );
    }

    /**
     * Verify that referencing a sub-field of a flattened field is rejected in a LOOKUP JOIN
     */
    public void testFlattenedSubFieldRejectionWithLookupJoin() {
        assertUnmappedLoadError(
            index1().addLanguagesLookup(),
            """
                FROM test
                | EVAL language_code = 1
                | LOOKUP JOIN languages_lookup ON language_code
                | EVAL x = field.languages
                """,
            allOf(
                containsString("Found 1 problem"),
                containsString(
                    "line 4:12: Loading subfield [field.languages] when parent [field] is of flattened field type is not supported with "
                        + "unmapped_fields=\"load\""
                )
            )
        );
    }

    /**
     * Verify that PromQL queries are rejected when unmapped_fields=load
     */
    public void testUnmappedFieldLoadRejectionWithPromQl() {
        TestAnalyzer analyzer = test().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES);

        assertUnmappedLoadError(
            analyzer,
            "PROMQL index=test step=5m avg(network.bytes_in)",
            allOf(containsString("Found 1 problem"), containsString("line 1:55: PROMQL is not supported with unmapped_fields=\"load\""))
        );

        assertUnmappedLoadError(
            analyzer,
            "PROMQL index=test step=5m rate(network.bytes_in[5m])",
            allOf(containsString("Found 1 problem"), containsString("line 1:55: PROMQL is not supported with unmapped_fields=\"load\""))
        );

        assertUnmappedLoadError(
            analyzer,
            "PROMQL index=test step=5m avg(network.bytes_in) + avg(network.bytes_out)",
            allOf(containsString("Found 1 problem"), containsString("line 1:55: PROMQL is not supported with unmapped_fields=\"load\""))
        );

        assertUnmappedLoadError(
            analyzer,
            "PROMQL index=test start=\"2025-01-01T00:00:00Z\" end=\"2025-01-01T01:00:00Z\" buckets=10 avg(network.bytes_in)",
            allOf(containsString("Found 1 problem"), containsString("line 1:114: PROMQL is not supported with unmapped_fields=\"load\""))
        );
    }

    /**
     * The commands that read or add columns of their own and so do not interact with {@code _unmapped_fields} are allowed, and the column
     * passes through them.
     */
    public void testLoadAllModeAllowsInferenceCommands() {
        for (String command : List.of(
            "| RERANK \"food\" ON first_name WITH { \"inference_id\" : \"reranking-inference-id\" }",
            "| COMPLETION CONCAT(\"x\", first_name) WITH { \"inference_id\" : \"completion-inference-id\" }"
        )) {
            LogicalPlan plan = test().addAnalysisTestsInferenceResolution()
                .statement(setUnmappedLoadAll("FROM test METADATA _score " + command));
            assertThat(command, Expressions.names(plan.output()), hasItem("_unmapped_fields"));
        }
    }

    public void testLoadAllModeAllowsInlineStats() {
        LogicalPlan plan = test().statement(setUnmappedLoadAll("""
            FROM test
            | INLINE STATS c = COUNT(*)
            | INLINE STATS m = MAX(salary) BY languages
            """));
        assertThat(Expressions.names(plan.output()), hasItems("c", "m"));
    }

    public void testLoadAllModeAllowsStats() {
        LogicalPlan plan = test().statement(setUnmappedLoadAll("FROM test | STATS c = COUNT(*) BY languages"));
        assertThat(Expressions.names(plan.output()), equalTo(List.of("c", "languages")));
    }

    public void testLoadAllModeAllowsStatsCombinedWithInlineStats() {
        LogicalPlan plan = test().statement(setUnmappedLoadAll("FROM test | INLINE STATS c = COUNT(*) | STATS s = SUM(c)"));
        assertThat(Expressions.names(plan.output()), equalTo(List.of("s")));
    }

    public void testLoadAllToleratesNonMatchingKeepWildcardThatLoadRejects() {
        String query = "FROM test | KEEP emp_no, _inde*, first_name, * | SORT emp_no";

        LogicalPlan loadAll = test().statement(setUnmappedLoadAll(query));
        List<String> names = Expressions.names(loadAll.output());
        assertThat(names.subList(0, 2), equalTo(List.of("emp_no", "first_name")));
        assertThat(names, not(hasItem("_index")));

        test().statementError(setUnmappedLoad(query), containsString("No matches found for pattern [_inde*]"));
    }

    public void testLoadAllModeAllowsSingleSubqueryInFrom() {
        test().statement(setUnmappedLoadAll("FROM (FROM test)"));
    }

    public void testLoadAllModeAllowsMainIndexPlusSubquery() {
        test().addLanguages().statement(setUnmappedLoadAll("FROM test, (FROM languages | WHERE language_code > 1)"));
        assertWarnings(nonLoadablePunksWarning(List.of("gender", "job")));
    }

    public void testLoadAllModeAllowsTwoSubqueriesWithoutMainIndex() {
        test().statement(setUnmappedLoadAll("FROM (FROM test),(FROM test)"));
    }

    public void testLoadAllModeAllowsThreeSubqueries() {
        test().statement(setUnmappedLoadAll("FROM (FROM test),(FROM test),(FROM test)"));
    }

    public void testLoadAllSubqueryEvalThenKeepExactNamesDoesNotExpand() {
        LogicalPlan plan = partialMappingTest().statement(setUnmappedLoadAll("""
            FROM (FROM partial_mapping_sample_data | WHERE message == "42"),
                 (FROM partial_mapping_sample_data | WHERE message == "Connected to 10.1.0.1!")
            | EVAL dur = unmapped_event_duration::long
            | KEEP message, dur
            | SORT message
            """));
        assertThat(Expressions.names(plan.output()), equalTo(List.of("message", "dur")));
    }

    public void testLoadAllSubqueryMappedConflictStaysUnsupported() {
        TestAnalyzer a = sampleDataAndSampleDataStr();
        for (String query : List.of(
            "FROM (FROM sample_data_str), (FROM sample_data)",
            "FROM (FROM sample_data_str METADATA _source), (FROM sample_data METADATA _source)"
        )) {
            LogicalPlan plan = a.statement(setUnmappedLoadAll(query));
            var clientIp = EsqlTestUtils.singleValue(plan.output().stream().filter(attr -> attr.name().equals("client_ip")).toList());
            assertThat(query, clientIp, instanceOf(UnsupportedAttribute.class));
            assertThat(query, ((UnsupportedAttribute) clientIp).originalTypes(), equalTo(List.of("keyword", "ip")));
        }
    }

    public void testLoadAllSubqueryDropIpMappingLeavesKeywordClientIp() {
        assertThat(clientIpAfterDroppingOneMappedBranch("", " | DROP client_ip").dataType(), equalTo(DataType.KEYWORD));
    }

    public void testLoadAllSubqueryDropKeywordMappingLeavesIpClientIp() {
        assertThat(clientIpAfterDroppingOneMappedBranch(" | DROP client_ip", "").dataType(), equalTo(DataType.IP));
    }

    public void testLoadAllSubqueryDropClientIpInEveryBranchIsUnknownColumn() {
        sampleDataAndSampleDataStr().statementError(setUnmappedLoadAll("""
            FROM (FROM sample_data_str METADATA _index | DROP client_ip), (FROM sample_data METADATA _index | DROP client_ip)
            | KEEP client_ip, _index
            """), containsString("Unknown column [client_ip]"));
    }

    private Attribute clientIpAfterDroppingOneMappedBranch(String sampleDataStrSuffix, String sampleDataSuffix) {
        LogicalPlan plan = sampleDataAndSampleDataStr().statement(
            setUnmappedLoadAll(
                "FROM (FROM sample_data_str METADATA _index"
                    + sampleDataStrSuffix
                    + "), (FROM sample_data METADATA _index"
                    + sampleDataSuffix
                    + ")\n| KEEP client_ip, _index"
            )
        );
        return EsqlTestUtils.singleValue(plan.output().stream().filter(attr -> attr.name().equals("client_ip")).toList());
    }

    private TestAnalyzer sampleDataAndSampleDataStr() {
        Map<String, EsField> mapping = new LinkedHashMap<>(loadMapping("mapping-sample_data.json"));
        mapping.put("client_ip", new EsField("client_ip", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
        return analyzer().addSampleData()
            .addIndex(
                new EsIndex(
                    "sample_data_str",
                    mapping,
                    Map.of("sample_data_str", new IndexProperties(IndexMode.STANDARD, 0)),
                    Map.of(),
                    Map.of()
                )
            );
    }

    public void testLoadAllSubqueryNonLoadableWarns() {
        var mapped = new EsIndex(
            "idx1",
            Map.of("tx", aggregateMetricDoubleField("tx")),
            Map.of("idx1", new IndexProperties(IndexMode.STANDARD, 0)),
            Map.of(),
            Map.of()
        );
        var unmapped = new EsIndex(
            "idx2",
            Map.of("id", keywordField("id")),
            Map.of("idx2", new IndexProperties(IndexMode.STANDARD, 0)),
            Map.of(),
            Map.of()
        );
        var plan = analyzer().addIndex(mapped).addIndex(unmapped).statement(setUnmappedLoadAll("FROM (FROM idx1), (FROM idx2) | KEEP tx"));
        var tx = EsqlTestUtils.singleValue(plan.output().stream().filter(a -> a.name().equals("tx")).toList());
        assertThat(tx.dataType(), equalTo(DataType.AGGREGATE_METRIC_DOUBLE));
        assertWarnings(nonLoadablePunksWarning(List.of("tx")));
    }

    public void testNonLoadablePunksWarningText() {
        assertThat(
            nonLoadablePunksWarning(List.of("a")),
            equalTo("Field [a] is unmapped in some indices and has no implicit conversion from KEYWORD; it is null in those indices")
        );
        assertThat(
            nonLoadablePunksWarning(List.of("a", "b")),
            equalTo(
                "Fields [a], [b] are unmapped in some indices and have no implicit conversion from KEYWORD; they are null in those indices"
            )
        );
    }

    private static final String VIEW_BOUNDARY_SINGULAR_ADVICE = "SET unmapped_fields does not affect the contents of a view, so this "
        + "field is null in its rows; to load it, the view definition must reference it under SET unmapped_fields=\"load\": ";
    private static final String VIEW_BOUNDARY_PLURAL_ADVICE = "SET unmapped_fields does not affect the contents of views, so these "
        + "fields are null in their rows; to load them, the view definitions must reference them under SET unmapped_fields=\"load\": ";

    private static AnalyzerContext.ViewBoundary viewBoundary(String viewName) {
        return new AnalyzerContext.ViewBoundary(null, viewName);
    }

    private static void addNullFills(
        Set<AnalyzerContext.ViewBoundaryNullFill> fills,
        AnalyzerContext.ViewBoundary boundary,
        String... fields
    ) {
        for (String field : fields) {
            fills.add(new AnalyzerContext.ViewBoundaryNullFill(boundary, field));
        }
    }

    /**
     * No null-fills, no warning; a single one reads in the singular.
     */
    public void testViewBoundaryNullFillWarningSingle() {
        Set<AnalyzerContext.ViewBoundaryNullFill> fills = new LinkedHashSet<>();
        assertThat(Analyzer.viewBoundaryNullFillWarning(fills), nullValue());
        addNullFills(fills, viewBoundary("v"), "a");
        assertThat(Analyzer.viewBoundaryNullFillWarning(fills), equalTo(VIEW_BOUNDARY_SINGULAR_ADVICE + "[a] in view [v]"));
    }

    /**
     * One warning for all view boundaries, with one entry per boundary in the order the fills were recorded. An entry names the
     * view whose definition SET the mode when it is not the caller's.
     */
    public void testViewBoundaryNullFillWarningEntries() {
        var v1 = viewBoundary("v1");
        var v2 = new AnalyzerContext.ViewBoundary("outer", "v2");
        Set<AnalyzerContext.ViewBoundaryNullFill> fills = new LinkedHashSet<>();
        addNullFills(fills, v1, "a");
        addNullFills(fills, v2, "c");
        addNullFills(fills, v1, "b");
        assertThat(
            Analyzer.viewBoundaryNullFillWarning(fills),
            equalTo(VIEW_BOUNDARY_PLURAL_ADVICE + "[a], [b] in view [v1]; [c] in view [v2] (SET by view [outer])")
        );

        // One view lacking two fields still reads as one view; one field lacking from two views still reads as one field.
        fills.clear();
        addNullFills(fills, v1, "a", "b");
        assertThat(
            Analyzer.viewBoundaryNullFillWarning(fills),
            startsWith("SET unmapped_fields does not affect the contents of a view, so these fields are null in its rows; to load them")
        );
        fills.clear();
        addNullFills(fills, v1, "a");
        addNullFills(fills, v2, "a");
        assertThat(
            Analyzer.viewBoundaryNullFillWarning(fills),
            startsWith("SET unmapped_fields does not affect the contents of views, so this field is null in their rows; to load it")
        );
    }

    /**
     * Views that lack the same fields under the same SET share one entry, so an index pattern over many similar views stays short,
     * also when their fields were filled in a different order. The same fields under another view's SET, or a different set of fields,
     * get their own entry.
     */
    public void testViewBoundaryNullFillWarningMergesViewsWithSameFields() {
        Set<AnalyzerContext.ViewBoundaryNullFill> fills = new LinkedHashSet<>();
        addNullFills(fills, viewBoundary("w0"), "a", "b");
        addNullFills(fills, viewBoundary("w1"), "b", "a");
        addNullFills(fills, viewBoundary("w2"), "a");
        addNullFills(fills, new AnalyzerContext.ViewBoundary("outer", "w3"), "a", "b");
        assertThat(
            Analyzer.viewBoundaryNullFillWarning(fills),
            equalTo(
                VIEW_BOUNDARY_PLURAL_ADVICE + "[a], [b] in views [w0], [w1]; [a] in view [w2]; [a], [b] in view [w3] (SET by view [outer])"
            )
        );
    }

    /**
     * At most {@link Analyzer#MAX_LISTED_VIEW_BOUNDARY_VIEW_NAMES} views are named; entries that no longer fit are only counted, and
     * their fields count only if no listed entry names them.
     */
    public void testViewBoundaryNullFillWarningCapsViews() {
        int max = Analyzer.MAX_LISTED_VIEW_BOUNDARY_VIEW_NAMES;
        int extra = randomIntBetween(1, 100);
        Set<AnalyzerContext.ViewBoundaryNullFill> fills = new LinkedHashSet<>();
        StringBuilder listed = new StringBuilder();
        for (int i = 0; i < max + extra; i++) {
            addNullFills(fills, viewBoundary("w" + i), "a");
            if (i < max) {
                listed.append(i == 0 ? "" : ", ").append("[w").append(i).append("]");
            }
        }
        assertThat(
            Analyzer.viewBoundaryNullFillWarning(fills),
            equalTo(
                "SET unmapped_fields does not affect the contents of views, so this field is null in their rows; to load it, the view "
                    + "definitions must reference it under SET unmapped_fields=\"load\": [a] in views "
                    + listed
                    + " and ["
                    + extra
                    + "] more"
            )
        );

        // Of the two entries that no longer fit, [a] is already named, so only [b] and [c] count as more fields.
        addNullFills(fills, viewBoundary("x"), "a", "b");
        addNullFills(fills, viewBoundary("y"), "c");
        assertThat(
            Analyzer.viewBoundaryNullFillWarning(fills),
            equalTo(
                VIEW_BOUNDARY_PLURAL_ADVICE + "[a] in views " + listed + " and [" + extra + "] more; and [2] more fields in [2] more views"
            )
        );
    }

    /**
     * The view that SET the mode counts against {@link Analyzer#MAX_LISTED_VIEW_BOUNDARY_VIEW_NAMES} too, as it is a view name the
     * warning prints. An entry that no longer fits is only counted, while a later entry that still fits is listed.
     */
    public void testViewBoundaryNullFillWarningCountsEveryViewName() {
        assertThat(Analyzer.MAX_LISTED_VIEW_BOUNDARY_VIEW_NAMES, equalTo(5));
        Set<AnalyzerContext.ViewBoundaryNullFill> fills = new LinkedHashSet<>();
        for (int i = 1; i <= 4; i++) {
            addNullFills(fills, viewBoundary("y" + i), "f" + i);
        }
        addNullFills(fills, new AnalyzerContext.ViewBoundary("outer", "x"), "b");
        addNullFills(fills, viewBoundary("z"), "g");
        assertThat(
            Analyzer.viewBoundaryNullFillWarning(fills),
            equalTo(
                VIEW_BOUNDARY_PLURAL_ADVICE
                    + "[f1] in view [y1]; [f2] in view [y2]; [f3] in view [y3]; [f4] in view [y4]; [g] in view [z]; "
                    + "and [1] more field in [1] more view"
            )
        );

        // The name of the view that SET the mode uses up the budget once it is printed: it and x leave room for three more views.
        fills.clear();
        addNullFills(fills, new AnalyzerContext.ViewBoundary("outer", "x"), "a");
        for (int i = 1; i <= 4; i++) {
            addNullFills(fills, viewBoundary("y" + i), "f" + i);
        }
        assertThat(
            Analyzer.viewBoundaryNullFillWarning(fills),
            equalTo(
                VIEW_BOUNDARY_PLURAL_ADVICE
                    + "[a] in view [x] (SET by view [outer]); [f1] in view [y1]; [f2] in view [y2]; [f3] in view [y3]; "
                    + "and [1] more field in [1] more view"
            )
        );
    }

    /**
     * At most {@link Analyzer#MAX_LISTED_VIEW_BOUNDARY_FIELDS} fields are named, counted across entries.
     */
    public void testViewBoundaryNullFillWarningCapsFields() {
        int max = Analyzer.MAX_LISTED_VIEW_BOUNDARY_FIELDS;
        int extra = randomIntBetween(1, 100);
        Set<AnalyzerContext.ViewBoundaryNullFill> fills = new LinkedHashSet<>();
        addNullFills(fills, viewBoundary("v1"), "a", "b");
        StringBuilder listed = new StringBuilder();
        for (int i = 0; i < max - 2 + extra; i++) {
            addNullFills(fills, viewBoundary("v2"), "f" + i);
            if (i < max - 2) {
                listed.append(i == 0 ? "" : ", ").append("[f").append(i).append("]");
            }
        }
        addNullFills(fills, viewBoundary("v3"), "a");
        String expected = VIEW_BOUNDARY_PLURAL_ADVICE + "[a], [b] in view [v1]; " + listed + " and [" + extra + "] more in view [v2]";
        assertThat(Analyzer.viewBoundaryNullFillWarning(fills), equalTo(expected + "; and [1] more view"));

        addNullFills(fills, viewBoundary("v4"), "g");
        assertThat(Analyzer.viewBoundaryNullFillWarning(fills), equalTo(expected + "; and [1] more field in [2] more views"));
    }

    /**
     * The warning names at most 20 fields. Any further fields, however long their names, only increment the {@code [M] more} count.
     */
    public void testNonLoadablePunksWarningListsAtMost20Fields() {
        assertThat(MAX_LISTED_NON_LOADABLE_PUNKS, equalTo(20));
        List<String> listed = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            listed.add("f" + i);
        }
        String atLimit = nonLoadablePunksWarning(listed);
        assertThat(atLimit, containsString("[f19] are unmapped"));
        assertThat(atLimit, not(containsString("more")));

        int extra = randomIntBetween(1, 1000);
        List<String> names = new ArrayList<>(listed);
        for (int i = 0; i < extra; i++) {
            names.add(randomAlphaOfLength(between(1, 100)));
        }
        String overLimit = nonLoadablePunksWarning(names);
        assertThat(overLimit, equalTo(atLimit.replace("[f19] are unmapped", "[f19] and [" + extra + "] more are unmapped")));
    }

    /**
     * Wide index patterns can have hundreds of partially unmapped fields without a KEYWORD conversion. They must all be reported in a
     * single warning that lists a bounded number of names, or the {@code Warning} headers become too large for some clients.
     * See https://github.com/elastic/elasticsearch/issues/161968.
     */
    public void testManyNonLoadablePunksEmitOneBoundedWarning() {
        int count = randomIntBetween(1, 60);
        List<String> names = new ArrayList<>(count);
        Map<String, EsField> mapping = new HashMap<>();
        for (int i = 0; i < count; i++) {
            String name = String.format(Locale.ROOT, "field_%03d", i);
            names.add(name);
            mapping.put(name, textField(name));
        }
        Collections.shuffle(names, random());

        // LOAD and LOAD_ALL treat partially unmapped fields the same.
        String query = "FROM idx* | KEEP " + String.join(", ", names);
        boolean loadAll = randomBoolean() && EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled();
        var plan = analyzer().addIndex(partialIndex(mapping, mapping.keySet()))
            .statement(loadAll ? setUnmappedLoadAll(query) : setUnmappedLoad(query));
        assertThat(Expressions.names(plan.output()), equalTo(names));

        // The fields are named in KEEP order, up to 20 of them.
        String listed = String.join(", ", names.subList(0, Math.min(count, 20)).stream().map(n -> "[" + n + "]").toList());
        String expected = count == 1
            ? "Field " + listed + " is unmapped in some indices and has no implicit conversion from KEYWORD; it is null in those indices"
            : "Fields "
                + listed
                + (count > 20 ? " and [" + (count - 20) + "] more" : "")
                + " are unmapped in some indices and have no implicit conversion from KEYWORD; they are null in those indices";
        assertWarnings(expected);
    }

    /**
     * Partially unmapped fields of a regular index pattern and fields that a LOAD_ALL subquery null-fills are reported in the same
     * warning and count towards the same limit of 20 named fields.
     */
    public void testLoadAllNonLoadablePunksAndSubqueryNullFillsShareOneLimit() {
        int punkCount = randomIntBetween(1, 20);
        int nullFillCount = randomIntBetween(21 - punkCount, 20);
        // The pt_* fields are partially unmapped in idx* but mapped in both subqueries, so they are reported only as PUNKs.
        Set<String> punks = new HashSet<>();
        Map<String, EsField> mainMapping = new HashMap<>();
        Map<String, EsField> sub1Mapping = new HashMap<>();
        Map<String, EsField> sub2Mapping = new HashMap<>();
        sub2Mapping.put("id", keywordField("id"));
        for (int i = 0; i < punkCount; i++) {
            String name = "pt_" + i;
            punks.add(name);
            mainMapping.put(name, textField(name));
            sub1Mapping.put(name, textField(name));
            sub2Mapping.put(name, textField(name));
        }
        // The tx_* fields only exist in sub1, so they are null-filled in the other branches.
        Set<String> nullFills = new HashSet<>();
        for (int i = 0; i < nullFillCount; i++) {
            String name = "tx_" + i;
            nullFills.add(name);
            sub1Mapping.put(name, aggregateMetricDoubleField(name));
        }
        var main = partialIndex(mainMapping, punks);
        var sub1 = new EsIndex("sub1", sub1Mapping, Map.of("sub1", new IndexProperties(IndexMode.STANDARD, 0)), Map.of(), Map.of());
        var sub2 = new EsIndex("sub2", sub2Mapping, Map.of("sub2", new IndexProperties(IndexMode.STANDARD, 0)), Map.of(), Map.of());
        analyzer().addIndex(main).addIndex(sub1).addIndex(sub2).statement(setUnmappedLoadAll("FROM idx*, (FROM sub1), (FROM sub2)"));

        List<String> warnings = threadContext.getResponseHeaders()
            .getOrDefault("Warning", List.of())
            .stream()
            .map(w -> HeaderWarning.extractWarningValueFromWarningHeader(w, true))
            .filter(w -> w.contains("no implicit conversion from KEYWORD"))
            .toList();
        assertThat(warnings, hasSize(1));
        String warning = warnings.getFirst();
        int total = punkCount + nullFillCount;
        assertThat(warning, containsString(" and [" + (total - 20) + "] more are unmapped in some indices"));
        String listedPart = warning.substring("Fields ".length(), warning.indexOf(" and ["));
        Set<String> listed = new HashSet<>();
        for (String bracketed : listedPart.split(", ")) {
            listed.add(bracketed.substring(1, bracketed.length() - 1));
        }
        assertThat(listed, hasSize(20));
        Set<String> all = new HashSet<>(punks);
        all.addAll(nullFills);
        assertTrue("listed fields " + listed + " must all be non-loadable", all.containsAll(listed));
        assertWarnings(warning);
    }

    public void testLoadAllModeAllowsSubqueryWithLookupJoin() {
        test().addLanguagesLookup().statement(setUnmappedLoadAll("""
            FROM test,
                (FROM test
                | EVAL language_code = languages
                | LOOKUP JOIN languages_lookup ON language_code)
            """));
    }

    /**
     * The {@code TS} command creates an {@link EsRelation} with {@link IndexMode#TIME_SERIES}, like any other source. A time-series
     * aggregation drops the {@code _unmapped_fields} column like any STATS, and a TS query without one returns it.
     */
    public void testLoadAllModeAcceptsTimeSeriesCommand() {
        LogicalPlan aggregated = test().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .statement(setUnmappedLoadAll("TS test | STATS MAX(RATE(network.bytes_in)) BY host"));
        assertThat(outputNames(aggregated), not(hasItem(UnmappedFieldsAttribute.ATTRIBUTE_NAME)));
        LogicalPlan rows = test().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .statement(setUnmappedLoadAll("TS test | SORT @timestamp | LIMIT 10"));
        assertThat(outputNames(rows), hasItem(UnmappedFieldsAttribute.ATTRIBUTE_NAME));
    }

    /**
     * With two groupings of the same name the last wins, and the aggregates refer to it. When the last is an unmapped field, which is
     * not resolved until the unmapped fields are, the aggregates used to bind to the first one, that the aggregate then drops.
     */
    public void testStatsGroupingTwiceByTheSameNameResolvesToTheLastWhenItIsUnmapped() {
        assertAggregateReferToTheGrouping("FROM test | STATS x = MAX(emp_no), y = COUNT(x) BY x = emp_no, x = does_not_exist", "y", 1);
    }

    /** Another unmapped grouping between the two of the same name does not change which of them the aggregates refer to. */
    public void testStatsGroupingTwiceByTheSameNameWithAnotherUnmappedGroupingInBetween() {
        String query = "FROM test | STATS y = COUNT(x), z = COUNT(w) BY x = emp_no, w = does_not_exist, x = does_not_exist2";
        assertAggregateReferToTheGrouping(query, "y", 2);
        assertAggregateReferToTheGrouping(query, "z", 1);
    }

    /** The mirror of the first: the last grouping of the name is mapped, and the first is unmapped. */
    public void testStatsGroupingTwiceByTheSameNameResolvesToTheLastWhenTheFirstIsUnmapped() {
        assertAggregateReferToTheGrouping("FROM test | STATS y = COUNT(x) BY x = does_not_exist, x = emp_no", "y", 1);
    }

    /**
     * Analyzes the query under each mode, and checks that every reference inside the aggregate {@code aggregate} is to the given
     * grouping. The references are those of that aggregate alone, not of the whole aggregate list: STATS adds an output reference for
     * each grouping, which would satisfy a check by name even when the argument of the aggregate is bound to another grouping.
     */
    private void assertAggregateReferToTheGrouping(String query, String aggregate, int grouping) {
        for (String mode : new String[] { "nullify", "load" }) {
            LogicalPlan plan = test().statement("SET unmapped_fields=\"" + mode + "\"; " + query);
            Aggregate stats = plan.collect(Aggregate.class).getFirst();
            NameId expected = as(stats.groupings().get(grouping), Alias.class).id();
            Alias function = as(stats.aggregates().stream().filter(a -> a.name().equals(aggregate)).findFirst().orElseThrow(), Alias.class);
            List<NameId> referenced = new ArrayList<>();
            function.child().forEachDown(ReferenceAttribute.class, reference -> referenced.add(reference.id()));
            assertThat(mode, referenced.isEmpty(), is(false));
            assertThat(mode, referenced, everyItem(equalTo(expected)));
        }
    }

    /**
     * PROMQL is rewritten into a TS aggregate before verification, so LOAD_ALL rejects it via the shared load-mode check - which names
     * the mode the user asked for - as well as via the allow-list.
     */
    public void testLoadAllModeRejectsPromQl() {
        test().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .statementError(
                setUnmappedLoadAll("PROMQL index=test step=5m avg(network.bytes_in)"),
                containsString("PROMQL is not supported with unmapped_fields=\"load_all\"")
            );
    }

    /**
     * The setting ends at the boundary of a view, so a view that does not set it may use PROMQL, though the query that uses the view
     * runs under LOAD_ALL. The same PROMQL written in the query itself is still rejected.
     */
    public void testLoadAllModeAllowsPromQlInsideAViewThatDoesNotLoad() {
        assumeTrue("Requires views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        String promql = "PROMQL index=test step=5m avg(network.bytes_in)";
        // A range selector makes the plan carry the time-series dimension nodes, which LOAD_ALL has to admit too.
        String promqlRate = "PROMQL index=test step=5m rate(network.bytes_in[5m])";
        TestAnalyzer analyzer = test().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES)
            .addView("promql_view", promql)
            .addView("promql_rate_view", promqlRate);

        analyzer.statement(setUnmappedLoadAll("FROM promql_view"));
        analyzer.statement(setUnmappedLoadAll("FROM promql_view | LIMIT 10"));
        analyzer.statement(setUnmappedLoadAll("FROM promql_rate_view"));
        analyzer.statementError(setUnmappedLoadAll(promql), containsString("PROMQL is not supported with unmapped_fields=\"load_all\""));
    }

    /**
     * A LOAD_ALL field referenced by EVAL is demand-loaded into the relation's output; a subsequent DROP removes it from scope.
     * Referencing the same field again in SORT (after the DROP) must fail: the field is no longer visible.
     */
    public void testLoadAllModeDroppedFieldReferencedInSort() {
        partialMappingTest().statementError(setUnmappedLoadAll("""
            FROM partial_mapping_sample_data
            | EVAL dur_secs = event_duration / 1000, nested_up = TO_UPPER(unmapped.nested)
            | DROP event_duration, unmapped.nested
            | SORT @timestamp, unmapped.nested
            """), containsString("Unknown column [unmapped.nested]"));
    }

    public void testLoadAllSubqueryDropInEveryBranchOuterEvalIsUnknownColumn() {
        partialMappingTest().statementError(setUnmappedLoadAll("""
            FROM (FROM partial_mapping_sample_data | WHERE message == "42" | DROP unmapped_message),
                 (FROM partial_mapping_sample_data | WHERE message == "Connected to 10.1.0.1!" | DROP unmapped_message)
            | EVAL upper = TO_UPPER(unmapped_message)
            | KEEP messag*, unmapped_mess*, upper
            | SORT message
            """), containsString("Unknown column [unmapped_message]"));
    }

    // nullify is allowed with PromQL (unlike load), but a field after the collapsing aggregate still fails.
    public void testUnmappedFieldNullifyWithPromQl() {
        TestAnalyzer analyzer = test().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES);

        assertTrue(analyzer.statement(setUnmappedNullify("PROMQL index=test step=5m sum(network.bytes_in)")).resolved());

        analyzer.statementError(
            setUnmappedNullify("PROMQL index=test step=5m sum(network.bytes_in) | EVAL x = does_not_exist"),
            containsString("Unknown column [does_not_exist]")
        );
    }

    /**
     * PROMQL nullifies a missing label or metric, so the session analyzes any query containing PROMQL with NULLIFY. A caller
     * SET keeps view boundaries, and the PROMQL body of a view without its own SET must still be nullified in its own scope
     * rather than fail with "Unknown column". The same holds for a view that sets {@code unmapped_fields="default"}, which asks
     * for PromQL's own behavior.
     */
    public void testCallerSetUnmappedNullifiesMissingLabelsInPromQlView() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        for (String body : List.of(
            "PROMQL index=k8s step=5m sum(network.total_bytes_in{no_such_label=\"x\"})",
            "PROMQL index=k8s step=5m sum(no_such_metric)",
            "SET unmapped_fields=\"default\"; PROMQL index=k8s step=5m sum(network.total_bytes_in{no_such_label=\"x\"})"
        )) {
            for (String query : List.of(setUnmappedNullify("FROM promql_view"), setUnmappedLoad("FROM promql_view"))) {
                LogicalPlan plan = analyzer().addK8s().addView("promql_view", body).statement(query);
                assertThat(body + " via " + query, plan.resolved(), is(true));
            }
        }
    }

    /** The PROMQL nullification stops at the view's output: a caller reference to a missing column is still null-filled. */
    public void testCallerSetUnmappedNullifyAfterPromQlView() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        LogicalPlan plan = analyzer().addK8s()
            .addView("promql_view", "PROMQL index=k8s step=5m bytes=(sum(network.total_bytes_in{no_such_label=\"x\"}))")
            .statement(setUnmappedNullify("FROM promql_view | KEEP bytes, step, does_not_exist"));
        assertThat(plan.resolved(), is(true));
        assertThat(Expressions.names(plan.output()), equalTo(List.of("bytes", "step", "does_not_exist")));
    }

    /** A non-PROMQL view keeps failing on its own missing columns: only PROMQL bodies get NULLIFY in the view's scope. */
    public void testCallerSetUnmappedDoesNotNullifyNonPromQlViewBody() {
        assumeTrue("Requires branching views", EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING.isEnabled());
        analyzer().addK8s()
            .addView("ts_view", "TS k8s | STATS max(network.total_bytes_in) BY no_such_label")
            .statementError(
                setUnmappedNullify("FROM ts_view"),
                allOf(containsString("in view [ts_view]"), containsString("Unknown column [no_such_label]"))
            );
    }

    /**
     * When unmapped_fields=load and an index has a partially mapped field that is not KEYWORD (e.g. LONG),
     * analysis must autocast to the mapped type if conversion was possible.
     */
    public void testLoadWithPartiallyMappedNonKeywordAutoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var esIndex = partialIndex(Map.of("partial_long", longField("partial_long")), Set.of("partial_long"));
        var plan = analyzer().addIndex(esIndex).statement(setUnmappedLoad("FROM idx* | WHERE partial_long > 0"));

        assertThat(plan, not(nullValue()));
        assertTwoLeggedPunkResolution(plan, "partial_long", DataType.LONG);
    }

    public void testLoadWithPartiallyMappedNonKeywordReportsAllFieldsAutoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var esIndex = partialIndex(
            Map.of("partial_long", longField("partial_long"), "partial_double", doubleField("partial_double")),
            Set.of("partial_long", "partial_double")
        );
        var plan = analyzer().addIndex(esIndex).statement(setUnmappedLoad("FROM idx* | SORT partial_long, partial_double"));
        assertThat(plan, not(nullValue()));

        // assert PUNKs are resolved
        assertTwoLeggedPunkResolution(plan, "partial_long", DataType.LONG);
        assertTwoLeggedPunkResolution(plan, "partial_double", DataType.DOUBLE);
    }

    public void testNullifyAllowsScoreKnnWithPartiallyMappedDenseVector() {
        assumeTrue("Requires OPTIONAL_FIELDS_NULLIFY_TECH_PREVIEW", EsqlCapabilities.Cap.OPTIONAL_FIELDS_NULLIFY_TECH_PREVIEW.isEnabled());

        var esIndex = partialIndex(Map.of("partial_dense", denseVectorField("partial_dense")), Set.of("partial_dense"));
        var plan = analyzer().addIndex(esIndex)
            .statement(setUnmappedNullify("FROM idx* | EVAL score = score(knn(partial_dense, [1, 2, 3])) | KEEP score"));
        assertThat(plan, not(nullValue()));
    }

    /**
     * An EVAL referencing both a partially unmapped non-keyword field and a field with a genuine type conflict
     * should report errors for both fields.
     */
    public void testDisallowLoadWithPartialNonKeywordAndTypeConflictInSameEval() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var conflicted = new InvalidMappedField(
            "conflicted",
            Map.of(DataType.LONG.typeName(), Set.of("idx_a"), DataType.DOUBLE.typeName(), Set.of("idx_b"))
        );
        var partialLong = new PotentiallyUnmappedSingleTypeEsField(longField("partial_long"), Set.of("idx_a", "idx_b"));
        var merged = new EsIndex(
            "idx*",
            Map.of("partial_long", partialLong, "conflicted", conflicted),
            Map.of(
                "idx_a",
                new IndexProperties(IndexMode.STANDARD, 0),
                "idx_b",
                new IndexProperties(IndexMode.STANDARD, 0),
                "idx_unmapped",
                new IndexProperties(IndexMode.STANDARD, 0)
            ),
            Map.of(),
            Map.of()
        );
        assertUnmappedLoadError(
            analyzer().addIndex("idx*", IndexResolution.valid(merged)),
            "FROM idx* | EVAL x = partial_long + 1, y = conflicted + 1",
            allOf(
                containsString("Found 1 problem"),
                containsString("line 1:72: Cannot use field [conflicted] due to ambiguities being mapped as [2] incompatible types:")
            )
        );
    }

    public void testAllowLoadWithPartialNonKeywordWhenFieldNotReferenced() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var esIndex = partialIndex(
            Map.of("partial_long", longField("partial_long"), "common", keywordField("common")),
            Set.of("partial_long")
        );
        var plan = analyzer().addIndex(esIndex).statement(setUnmappedLoad("FROM idx* | KEEP common"));
        var limit = as(plan, Limit.class);
        // partial_long must not appear in the output — only the non-PUNK field that was explicitly kept
        assertThat(Expressions.names(limit.output()), is(List.of("common")));
        assertThat(limit.output().getFirst().dataType(), is(DataType.KEYWORD));
    }

    /**
     * Comma-separated {@code FROM} resolves to one merged {@link EsIndex} named {@code idx_a,idx_b}; partial-field checks must use that
     * resolution (see {@link IndexResolution#matches}).
     */
    public void testAllowLoadCommaSeparatedIndicesWhenPartialNonKeywordUnused() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var pattern = "idx_a,idx_b";
        var partialLong = new PotentiallyUnmappedSingleTypeEsField(longField("partial_long"), Set.of("idx_a"));
        var merged = new EsIndex(
            pattern,
            Map.of("partial_long", partialLong, "common", keywordField("common")),
            Map.of("idx_a", new IndexProperties(IndexMode.STANDARD, 0), "idx_b", new IndexProperties(IndexMode.STANDARD, 0)),
            Map.of(),
            Map.of()
        );
        var plan = analyzer().addIndex(pattern, IndexResolution.valid(merged))
            .statement(setUnmappedLoad("FROM idx_a, idx_b | KEEP common"));
        assertThat(plan, not(nullValue()));
    }

    public void testDisallowLoadCommaSeparatedIndicesWhenPartialNonKeywordUsed() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var pattern = "idx_a,idx_b";
        var partialLong = new PotentiallyUnmappedSingleTypeEsField(longField("partial_long"), Set.of("idx_a"));
        var merged = new EsIndex(
            pattern,
            Map.of("partial_long", partialLong, "common", keywordField("common")),
            Map.of("idx_a", new IndexProperties(IndexMode.STANDARD, 0), "idx_b", new IndexProperties(IndexMode.STANDARD, 0)),
            Map.of(),
            Map.of()
        );

        var plan = analyzer().addIndex(merged).statement(setUnmappedLoad("FROM idx_a, idx_b | WHERE partial_long > 0"));
        assertThat(plan, not(nullValue()));
        assertTwoLeggedPunkResolution(plan, "partial_long", DataType.LONG);
    }

    public void testAllowLoadFromOnlyWhenPartialNonKeywordUnused() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var esIndex = partialIndex(Map.of("partial_long", longField("partial_long")), Set.of("partial_long"));
        var plan = analyzer().addIndex(esIndex).statement(setUnmappedLoad("FROM idx*"));
        assertThat(plan, not(nullValue()));
    }

    public void testLoadWithPartiallyMappedNonKeywordInRenameAutoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var esIndex = partialIndex(
            Map.of("partial_long", longField("partial_long"), "common", keywordField("common")),
            Set.of("partial_long")
        );
        var analyzer = analyzer().addIndex(esIndex);

        var plan = analyzer.statement(setUnmappedLoad("FROM idx* | RENAME partial_long AS pl"));
        assertThat(plan, not(nullValue()));
        assertTwoLeggedPunkResolution(plan, "partial_long", DataType.LONG);

        plan = analyzer.statement(setUnmappedLoad("FROM idx* | RENAME common as c, partial_long AS pl"));
        assertThat(plan, not(nullValue()));
        assertTwoLeggedPunkResolution(plan, "partial_long", DataType.LONG);
    }

    public void testNonLoadablePunkWarnsWhenInOutputNotWhenExcluded() {
        assumeTrue(
            "Requires OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK",
            EsqlCapabilities.Cap.OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK.isEnabled()
        );

        var kept = new EsField("kept_amd", DataType.AGGREGATE_METRIC_DOUBLE, emptyMap(), true, EsField.TimeSeriesFieldType.NONE);
        var excluded = new EsField("excluded_amd", DataType.AGGREGATE_METRIC_DOUBLE, emptyMap(), true, EsField.TimeSeriesFieldType.NONE);
        var esIndex = partialIndex(
            Map.of("kept_amd", kept, "excluded_amd", excluded, "common", keywordField("common")),
            Set.of("kept_amd", "excluded_amd")
        );
        var analyzer = analyzer().addIndex(esIndex);

        var plan = analyzer.statement(setUnmappedLoad("FROM idx* | KEEP kept_amd, common"));
        var keptAttr = EsqlTestUtils.singleValue(plan.output().stream().filter(a -> a.name().equals("kept_amd")).toList());
        assertThat(keptAttr.dataType(), equalTo(DataType.AGGREGATE_METRIC_DOUBLE));
        assertWarnings(nonLoadablePunksWarning(List.of("kept_amd")));
    }

    public void testNonLoadablePunkWarnsUnderBareFrom() {
        assumeTrue(
            "Requires OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK",
            EsqlCapabilities.Cap.OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK.isEnabled()
        );

        var plan = analyzer().addIndex(partialAmdAndCommonIndex()).statement(setUnmappedLoad("FROM idx*"));
        var attr = EsqlTestUtils.singleValue(plan.output().stream().filter(a -> a.name().equals("partial_amd")).toList());
        assertThat(attr.dataType(), equalTo(DataType.AGGREGATE_METRIC_DOUBLE));
        assertWarnings(nonLoadablePunksWarning(List.of("partial_amd")));
    }

    public void testNonLoadablePunkWarnsUnderKeepWildcard() {
        assumeTrue(
            "Requires OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK",
            EsqlCapabilities.Cap.OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK.isEnabled()
        );

        var plan = analyzer().addIndex(partialAmdAndCommonIndex()).statement(setUnmappedLoad("FROM idx* | KEEP *"));
        var attr = EsqlTestUtils.singleValue(plan.output().stream().filter(a -> a.name().equals("partial_amd")).toList());
        assertThat(attr.dataType(), equalTo(DataType.AGGREGATE_METRIC_DOUBLE));
        assertWarnings(nonLoadablePunksWarning(List.of("partial_amd")));
    }

    public void testNonLoadablePunkNoWarnWhenExcludedByKeepWildcard() {
        assumeTrue(
            "Requires OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK",
            EsqlCapabilities.Cap.OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK.isEnabled()
        );

        // partial_amd is excluded by the wildcard, so it never reaches the output and must not warn.
        var plan = analyzer().addIndex(partialAmdAndCommonIndex()).statement(setUnmappedLoad("FROM idx* | KEEP comm*"));
        var attr = EsqlTestUtils.singleValue(plan.output());
        assertThat(attr.name(), equalTo("common"));
    }

    public void testNonLoadablePunkNoWarnWhenDropped() {
        assumeTrue(
            "Requires OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK",
            EsqlCapabilities.Cap.OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK.isEnabled()
        );

        // A dropped PUNK, whether named explicitly or matched by a wildcard, leaves the output and must not warn.
        for (String query : List.of("FROM idx* | DROP partial_amd", "FROM idx* | DROP partial*")) {
            var plan = analyzer().addIndex(partialAmdAndCommonIndex()).statement(setUnmappedLoad(query));
            var attr = EsqlTestUtils.singleValue(plan.output());
            assertThat("query [" + query + "]", attr.name(), equalTo("common"));
        }
    }

    public void testNonLoadablePunkDirectCastLeavesKeptRawFieldAsFallback() {
        assumeTrue(
            "Requires OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK",
            EsqlCapabilities.Cap.OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK.isEnabled()
        );

        var field = "partial_amd";
        var esIndex = partialIndex(Map.of(field, aggregateMetricDoubleField(field)), Set.of(field));
        var plan = analyzer().addIndex(esIndex)
            .statement(setUnmappedLoad("FROM idx* | EVAL x = " + field + "::keyword | KEEP x, " + field));
        // The cast loads into a separate KEYWORD attribute (x); the kept raw field keeps its own identity, stays an
        // AGGREGATE_METRIC_DOUBLE null fallback, and therefore still warns.
        var x = EsqlTestUtils.singleValue(plan.output().stream().filter(a -> a.name().equals("x")).toList());
        assertThat(x.dataType(), equalTo(DataType.KEYWORD));
        var raw = EsqlTestUtils.singleValue(plan.output().stream().filter(a -> a.name().equals(field)).toList());
        assertThat(raw.dataType(), equalTo(DataType.AGGREGATE_METRIC_DOUBLE));
        assertTrue(
            "Expected x to load unmapped rows from _source via a KEYWORD union",
            unionFields(plan).stream().anyMatch(u -> u.getDataType() == DataType.KEYWORD && u.getUnmappedConversionExpression() != null)
        );
        assertWarnings(nonLoadablePunksWarning(List.of(field)));
    }

    public void testNonLoadablePunkEvalSameNameOverrideDoesNotWarn() {
        assumeTrue(
            "Requires OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK",
            EsqlCapabilities.Cap.OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK.isEnabled()
        );

        var plan = analyzer().addIndex(partialAmdAndCommonIndex())
            .statement(setUnmappedLoad("FROM idx* | EVAL partial_amd = partial_amd :: keyword"));
        var attr = EsqlTestUtils.singleValue(plan.output().stream().filter(a -> a.name().equals("partial_amd")).toList());
        assertThat(attr.dataType(), equalTo(DataType.KEYWORD));
    }

    public void testNonLoadablePunkNoWarningWhenVerifierFails() {
        assumeTrue(
            "Requires OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK",
            EsqlCapabilities.Cap.OPTIONAL_FIELDS_WARN_NON_LOADABLE_PUNK.isEnabled()
        );

        var analyzer = analyzer().addIndex(partialAmdAndCommonIndex());
        var e = expectThrows(VerificationException.class, () -> analyzer.statement(setUnmappedLoad("FROM idx* | WHERE common | LIMIT 10")));
        assertThat(e.getMessage(), containsString("Condition expression needs to be boolean, found [KEYWORD]"));
        assertWarnings();
    }

    public void testLoadWithPartiallyMappedNonKeywordInSortAutoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var esIndex = partialIndex(Map.of("partial_long", longField("partial_long")), Set.of("partial_long"));
        var plan = analyzer().addIndex(esIndex).statement(setUnmappedLoad("FROM idx* | SORT partial_long"));
        assertThat(plan, not(nullValue()));
        assertTwoLeggedPunkResolution(plan, "partial_long", DataType.LONG);
    }

    /**
     * Same rule as {@link #testLoadWithPartiallyMappedNonKeywordAutoCast} exercised through additional commands
     * ({@code CHANGE_POINT} and {@code MV_EXPAND}) to ensure the check is not accidentally tied to a specific command.
     * A regression that bypasses the verifier for one of these commands would cause its test to fail.
     */
    public void testLoadWithPartiallyMappedNonKeywordInChangePointAutoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());
        assumeTrue("Requires CHANGE_POINT", EsqlCapabilities.Cap.CHANGE_POINT.isEnabled());

        var esIndex = partialIndex(
            Map.of(
                "partial_long",
                longField("partial_long"),
                "@timestamp",
                new EsField("@timestamp", DataType.DATETIME, emptyMap(), true, EsField.TimeSeriesFieldType.NONE)
            ),
            Set.of("partial_long")
        );

        var plan = analyzer().addIndex(esIndex)
            .statement(setUnmappedLoad("FROM idx* | CHANGE_POINT partial_long ON @timestamp AS type, pvalue"));
        assertThat(plan, not(nullValue()));
        assertTwoLeggedPunkResolution(plan, "partial_long", DataType.LONG);
    }

    /** See {@link #testLoadWithPartiallyMappedNonKeywordInChangePointAutoCast}. */
    public void testAllowLoadWithPartiallyMappedNonKeywordInMvExpand() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var esIndex = partialIndex(Map.of("partial_long", longField("partial_long")), Set.of("partial_long"));
        var plan = analyzer().addIndex(esIndex).statement(setUnmappedLoad("FROM idx* | MV_EXPAND partial_long"));

        assertThat(plan, not(nullValue()));
        assertTwoLeggedPunkResolution(plan, "partial_long", DataType.LONG);
    }

    public void testLoadWithPartiallyMappedNonKeywordDottedPathAutoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var sub = new PotentiallyUnmappedSingleTypeEsField(longField("sub"), Set.of("idx_mapped"));
        var obj = new EsField("obj", DataType.OBJECT, Map.of("sub", sub), true, EsField.TimeSeriesFieldType.NONE);
        var esIndex = new EsIndex(
            "idx*",
            Map.of("obj", obj),
            Map.of("idx_mapped", new IndexProperties(IndexMode.STANDARD, 0)),
            Map.of(),
            Map.of()
        );

        var plan = analyzer().addIndex(esIndex).statement(setUnmappedLoad("FROM idx* | SORT `obj.sub`"));
        assertThat(plan, not(nullValue()));
        assertTwoLeggedPunkResolution(plan, "obj.sub", DataType.LONG);
    }

    /**
     * {@code @timestamp} resolved as date/date_nanos union across two indices, with a third index where it is outright unmapped. Under
     * {@code unmapped_fields=load}, this still fails because {@code @timestamp} is partially unmapped and used in {@code WHERE}.
     */
    public void testDisallowLoadWithPartialUnionTimestampInWhere() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var pattern = "sample_data,sample_data_ts_nanos,no_mapping_sample_data";
        var tsField = InvalidMappedField.potentiallyUnmapped(
            "@timestamp",
            Map.of(DataType.DATETIME.typeName(), Set.of("sample_data"), DataType.DATE_NANOS.typeName(), Set.of("sample_data_ts_nanos"))
        );
        var merged = new EsIndex(
            pattern,
            Map.of("@timestamp", tsField),
            Map.of(
                "sample_data",
                new IndexProperties(IndexMode.STANDARD, 0),
                "sample_data_ts_nanos",
                new IndexProperties(IndexMode.STANDARD, 0),
                "no_mapping_sample_data",
                new IndexProperties(IndexMode.STANDARD, 0)
            ),
            Map.of(),
            Map.of()
        );
        assertUnmappedLoadError(
            analyzer().addIndex(pattern, IndexResolution.valid(merged)),
            "FROM sample_data, sample_data_ts_nanos, no_mapping_sample_data METADATA _index "
                + "| WHERE @timestamp == \"2021-01-01\"::date_nanos",
            allOf(
                containsString("Found 1 problem"),
                containsString("line 1:116: Cannot use field [@timestamp] due to ambiguities being mapped as [3] incompatible types: "),
                containsString("[keyword] due to loading from _source"),
                containsString("[date_nanos] in [sample_data_ts_nanos]"),
                containsString("[datetime] in [sample_data]")
            )
        );
    }

    public void testAllowLoadWithKeepDrop() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var esIndex = partialIndex(
            Map.of("partial_long", longField("partial_long"), "common", keywordField("common")),
            Set.of("partial_long")
        );
        var analyzer = analyzer().addIndex(esIndex);

        String[] queries = new String[] {
            "FROM idx* | KEEP common",
            "FROM idx* | KEEP partial_long",
            "FROM idx* | KEEP partial_long, common",
            "FROM idx* | KEEP c*, p*",
            "FROM idx* | DROP partial_long",
            "FROM idx* | DROP common",
            "FROM idx* | DROP c*",
            "FROM idx* | DROP p*",
            "FROM idx* | DROP partial_long | KEEP common", };
        String suffix = randomFrom("", "| EVAL foo = 1", "| STATS count(*)", "| LIMIT 10");
        LogicalPlan plan;
        for (String query : queries) {
            plan = analyzer.statement(setUnmappedLoad(query + suffix));
            assertThat(plan, not(nullValue()));
        }
    }

    public void testAllowLoadWithPartiallyMappedKeyword() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var esIndex = partialIndex(Map.of("partial_type_keyword", keywordField("partial_type_keyword")), Set.of("partial_type_keyword"));
        var plan = analyzer().addIndex(esIndex).statement(setUnmappedLoad("FROM idx* | KEEP partial_type_keyword"));
        assertThat(plan, not(nullValue()));
    }

    public void testNullifyWithPartiallyMappedNonKeywordDoesNotFail() {
        assumeTrue("Requires OPTIONAL_FIELDS_NULLIFY_TECH_PREVIEW", EsqlCapabilities.Cap.OPTIONAL_FIELDS_NULLIFY_TECH_PREVIEW.isEnabled());

        var esIndex = partialIndex(Map.of("partial_long", longField("partial_long")), Set.of("partial_long"));
        var plan = analyzer().addIndex(esIndex).statement(setUnmappedNullify("FROM idx* | WHERE partial_long IS NOT NULL"));
        assertThat(plan, not(nullValue()));
    }

    /**
     * With {@code unmapped_fields=load}, a partially unmapped non-KEYWORD field present in the index but not referenced downstream of
     * {@code FROM} imposes no constraints and must analyze cleanly.
     */
    public void testPartiallyUnmappedNonKeywordIsAllowedWithLoad_WhenNotReferenced() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        var esIndex = partialIndex(Map.of("partial_long", longField("partial_long")), Set.of("partial_long"));
        // partial_long is in the index but not referenced in any downstream expression — no PUNK violation
        assertNotNull(analyzer().addIndex(esIndex).statement("SET unmapped_fields=\"load\"; FROM idx*"));
    }

    private Matcher<String> unmappedLoadAndFlattenedSubfieldHelper(String... pairs) {
        assert pairs.length % 2 == 0;
        String errorMessage =
            "Loading subfield [%s] when parent [%s] is of flattened field type is not supported with unmapped_fields=\"load\"";
        List<Matcher<? super String>> errors = new ArrayList<>();

        for (int i = 0; i < pairs.length; i += 2) {
            errors.add(containsString(String.format(Locale.ROOT, errorMessage, pairs[i], pairs[i + 1])));
        }

        return allOf(errors);
    }

    private void assertUnmappedFailure(TestAnalyzer analyzer, String query, String... failures) {
        for (var statement : List.of(setUnmappedNullify(query), setUnmappedLoad(query))) {
            analyzer.statementError(statement, allOf(() -> Iterators.map(Iterators.forArray(failures), Matchers::containsString)));
        }
    }

    /**
     * Assert that the plan contains exactly one {@link UnionTypeEsField} of the passed type. This is a proxy to the idea that
     * the two-legged PUNK was correctly resolved by the analyzer rule.
     */
    private void assertTwoLeggedPunkResolution(LogicalPlan plan, String name, DataType type) {
        Set<UnionTypeEsField> fields = new HashSet<>();

        plan.forEachExpressionDown(FieldAttribute.class, fa -> {
            if (fa.name().equals(name) && fa.field() instanceof UnionTypeEsField field) {
                fields.add(field);
            }
        });

        String msg = String.format(
            Locale.ROOT,
            "Expected exactly one %s field [%s] of type [UnionTypeEsField]. Got %s.",
            name,
            type,
            fields.size()
        );

        assertThat(msg, fields, hasSize(1));

        UnionTypeEsField field = fields.iterator().next();

        assertEquals(field.getDataType(), type);
        assertThat(field.getConversionExpressions().isEmpty(), is(false));
        assertThat(field.getUnmappedConversionExpression(), notNullValue());
    }

    private TestAnalyzer index1() {
        Map<String, EsField> mapping = Map.of("field", new UnsupportedEsField("field", List.of("flattened")));
        return analyzer().addIndex(
            new EsIndex("test", mapping, Map.of("test", new IndexProperties(IndexMode.STANDARD, 0)), Map.of(), Map.of())
        );
    }

    private static void assertUnmappedLoadError(TestAnalyzer analyzer, String query, Matcher<String> matcher) {
        analyzer.statementError(setUnmappedLoad(query), matcher);
    }

    private void typeConflictVerificationFailure(String statement, Map<IndexPattern, IndexResolution> indexResolutions) {
        TestAnalyzer ta = analyzer();
        for (var entry : indexResolutions.entrySet()) {
            ta.addIndex(entry.getKey().indexPattern(), entry.getValue());
        }
        var e = expectThrows(VerificationException.class, () -> ta.statement(statement));
        assertThat(e.getMessage(), containsString("Cannot use field [message]"));
    }

    private static EsIndex partialIndex(Map<String, EsField> mapping, Set<String> partialFieldNames) {
        Set<String> mappedIndices = Set.of("idx_mapped");
        Map<String, EsField> wrappedMapping = new HashMap<>(mapping);
        for (String fieldName : partialFieldNames) {
            wrappedMapping.compute(
                fieldName,
                (k, field) -> IndexResolver.wrapPartiallyUnmappedField(field, fieldName, fieldName, mappedIndices)
            );
        }
        return new EsIndex("idx*", wrappedMapping, Map.of("idx_mapped", new IndexProperties(IndexMode.STANDARD, 0)), Map.of(), Map.of());
    }

    private static EsIndex partialAmdAndCommonIndex() {
        return partialIndex(
            Map.of("partial_amd", aggregateMetricDoubleField("partial_amd"), "common", keywordField("common")),
            Set.of("partial_amd")
        );
    }

    private static EsField longField(String name) {
        return new EsField(name, DataType.LONG, emptyMap(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static EsField doubleField(String name) {
        return new EsField(name, DataType.DOUBLE, emptyMap(), true, EsField.TimeSeriesFieldType.NONE);
    }

    public void testNoConverterPunkDirectCastLoadsUnmapped() {
        var esIndex = partialIndex(Map.of("partial_text", textField("partial_text")), Set.of("partial_text"));
        var plan = analyzer().addIndex(esIndex).statement(setUnmappedLoad("FROM idx* | EVAL x = partial_text::keyword | KEEP x"));
        assertTrue(
            "Expected a KEYWORD union with an unmapped conversion (unmapped rows loaded from _source)",
            unionFields(plan).stream().anyMatch(u -> u.getDataType() == DataType.KEYWORD && u.getUnmappedConversionExpression() != null)
        );
    }

    /**
     * Casting a <em>renamed</em> no-converter PUNK falls back (unmapped rows become {@code null}) instead of loading the unmapped leg:
     * {@code ResolveUnionTypes} only loads it for a cast directly on the field's own {@link FieldAttribute}, like a genuine union type.
     */
    public void testNoConverterPunkRenameThenCastDoesNotLoadUnmapped() {
        var esIndex = partialIndex(Map.of("partial_text", textField("partial_text")), Set.of("partial_text"));
        var plan = analyzer().addIndex(esIndex)
            .statement(setUnmappedLoad("FROM idx* | RENAME partial_text AS pt | EVAL x = pt::keyword | KEEP x"));
        var attr = EsqlTestUtils.singleValue(plan.output());
        assertThat(attr.name(), equalTo("x"));
        assertThat(attr.dataType(), equalTo(DataType.KEYWORD));
        assertThat(unionFields(plan), Matchers.empty());
        // The cast targets the renamed alias, not the field itself, so the unmapped leg is not loaded and partial_text falls back to null.
        assertWarnings(nonLoadablePunksWarning(List.of("partial_text")));
    }

    /**
     * Reproducer for #150375.
     */
    public void testTwoLeggedPunkExplicitCastRejectingMappedTypeFails() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        analyzer().addIndex(partialIpIndex())
            .statementError(
                setUnmappedLoad("FROM idx* | EVAL x = partial_ip::integer | KEEP x"),
                containsString("Mapped types [ip] of partially unmapped field [partial_ip] cannot be accepted in [partial_ip::integer]")
            );
    }

    /**
     * Reproducer for #150375.
     */
    public void testTwoLeggedPunkConvertFunctionRejectingKeywordFails() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        analyzer().addIndex(partialIpIndex())
            .statementError(
                setUnmappedLoad("FROM idx* | EVAL x = TO_DEGREES(partial_ip) | KEEP x"),
                containsString("[partial_ip] is loaded as [KEYWORD] where unmapped, but [TO_DEGREES(partial_ip)] does not accept [KEYWORD]")
            );
    }

    private static EsIndex partialIpIndex() {
        return partialIndex(
            Map.of("partial_ip", new EsField("partial_ip", DataType.IP, emptyMap(), true, EsField.TimeSeriesFieldType.NONE)),
            Set.of("partial_ip")
        );
    }

    private static final List<DataType> SMALL_NUMERIC_TYPES = List.of(
        DataType.SHORT,
        DataType.BYTE,
        DataType.FLOAT,
        DataType.HALF_FLOAT,
        DataType.SCALED_FLOAT
    );

    /** Regression test for #151525. Verify we key by the unwidened type (e.g., {@code SHORT}), not the wide one (e.g., {@code INTEGER}). */
    public void testTwoLeggedPunkSmallNumericExplicitCastUsesOriginalTypeAsKey() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        for (DataType dt : SMALL_NUMERIC_TYPES) {
            DataType widened = dt.widenSmallNumeric();
            String sortField = "sort_field";
            String smallTypeField = "f";
            EsIndex esIndex = partialIndex(
                Map.of(
                    sortField,
                    new EsField(sortField, DataType.INTEGER, emptyMap(), true, EsField.TimeSeriesFieldType.NONE),
                    smallTypeField,
                    new EsField(smallTypeField, dt, Collections.emptyMap(), true, EsField.TimeSeriesFieldType.NONE)
                ),
                Set.of(smallTypeField)
            );
            String castFn = widened == DataType.INTEGER ? "to_integer" : "to_double";
            LogicalPlan plan = analyzer().minimumTransportVersion(CompactMultiTypeEsField.CompactMultiTypeEsField)
                .addIndex(esIndex)
                .statement(setUnmappedLoad(Strings.format("FROM idx* | EVAL x = %s(%s) | SORT sort_field", castFn, smallTypeField)));

            Holder<CompactMultiTypeEsField> field = new Holder<>();
            plan.forEachExpressionDown(FieldAttribute.class, fa -> {
                if (fa.field().getName().equals(smallTypeField) && fa.field() instanceof CompactMultiTypeEsField c) {
                    field.set(c);
                }
            });
            CompactMultiTypeEsField compact = field.get();
            assertThat("Widened data type for " + dt + " (explicit cast)", compact.getDataType(), is(widened));
            assertThat(
                "typeToConversionExpressions for explicitly-cast partially-unmapped " + dt + " must use the original type as key",
                compact.getTypeToConversionExpressions().keySet(),
                equalTo(Set.of(dt))
            );
            assertThat(
                "Inner field of the convert function for " + dt + " (explicit cast) must keep the original type",
                ((AbstractConvertFunction) compact.getTypeToConversionExpressions().get(dt)).field().dataType(),
                is(dt)
            );
            assertThat(
                "unmappedConversionExpression (explicit cast) inner field must be KEYWORD",
                ((AbstractConvertFunction) compact.getUnmappedConversionExpression()).field().dataType(),
                is(DataType.KEYWORD)
            );
        }
    }

    /** Regression test for #152997. */
    public void testTwoLeggedPunkSmallNumericImplicitAutoCast() {
        assumeTrue("Requires OPTIONAL_FIELDS_V5", EsqlCapabilities.Cap.OPTIONAL_FIELDS_V5.isEnabled());

        for (DataType dt : SMALL_NUMERIC_TYPES) {
            EsIndex esIndex = partialIndex(
                Map.of("f", new EsField("f", dt, emptyMap(), true, EsField.TimeSeriesFieldType.NONE)),
                Set.of("f")
            );
            var plan = analyzer().addIndex(esIndex).statement(setUnmappedLoad("FROM idx* | SORT f"));
            assertThat(plan, not(nullValue()));
            assertTwoLeggedPunkResolution(plan, "f", dt.widenSmallNumeric());
        }
    }

    private static EsField denseVectorField(String name) {
        return new EsField(name, DataType.DENSE_VECTOR, emptyMap(), true, EsField.TimeSeriesFieldType.NONE);
    }

    public void testUnmappedFieldsDefaultWithQueryStringFullTextFunctionsDoesNotLoadUnmappedFields() {
        var analyzer = test();
        for (var function : List.of(
            Map.entry(EsqlCapabilities.Cap.QSTR_FUNCTION, "qstr(\"first_name: foo\")"),
            Map.entry(EsqlCapabilities.Cap.KQL_FUNCTION, "kql(\"first_name: foo\")")
        )) {
            if (function.getKey().isEnabled()) {
                analyzer.statementError(
                    "FROM test | WHERE " + function.getValue() + " | EVAL x = LENGTH(does_not_exist_field) | KEEP x",
                    containsString("Unknown column [does_not_exist_field]")
                );
            }
        }
    }

    private static EsField textField(String name) {
        return new EsField(name, DataType.TEXT, emptyMap(), false, EsField.TimeSeriesFieldType.NONE);
    }

    private static EsField aggregateMetricDoubleField(String name) {
        return new EsField(name, DataType.AGGREGATE_METRIC_DOUBLE, emptyMap(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static List<UnionTypeEsField> unionFields(LogicalPlan plan) {
        List<UnionTypeEsField> unions = new ArrayList<>();
        plan.forEachExpressionDown(FieldAttribute.class, fa -> {
            if (fa.field() instanceof UnionTypeEsField u) {
                unions.add(u);
            }
        });
        return unions;
    }
}
