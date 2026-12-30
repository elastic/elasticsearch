/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.rest.generative;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.GenerativeFeature;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator;
import org.elasticsearch.xpack.esql.generator.command.pipe.FillNullGenerator;
import org.elasticsearch.xpack.esql.generator.command.pipe.IpLocationGenerator;
import org.elasticsearch.xpack.esql.generator.command.pipe.SubqueryJoinGenerator;
import org.elasticsearch.xpack.esql.generator.command.source.FromGenerator;
import org.elasticsearch.xpack.esql.generator.function.FullTextFunctionGenerator;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Tests the predicates that classify known generative-test failures as allowed failures,
 * and the schema-propagation helpers used by the generative pipeline.
 */
public class GenerativeRestTestTests extends ESTestCase {

    public void testFullTextAfterSubqueryMatchesLimitInsideSubquery() {
        String query = "FROM books, (FROM books | LIMIT 1) | WHERE match(title, \"quick\")";
        String error = "verification_exception: line 1:13: [MATCH] function cannot be used after LIMIT";

        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testFullTextAfterSubqueryMatchesMultiSourceSubqueryMessage() {
        String query = "FROM all_types, (FROM colors | MV_EXPAND hex_code) | WHERE match_phrase(hex_code, \"world search\")";
        String error = "verification_exception: line 1:973: [MATCH_PHRASE] function cannot be used after "
            + "all_types,(from colors | mv_expand hex_code)";

        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testFullTextAfterSubqueryMatchesSubqueryFirstMultiSourceMessage() {
        String query = "FROM (FROM message_types | KEEP type | DROP type),no_mapping_sample_data,service_owners "
            + "| WHERE match_phrase(service_id, \"fox world\")";
        String error = "verification_exception: line 1:91: [MATCH_PHRASE] function cannot be used after "
            + "(from message_types | keep type | drop type),no_mapping_sample_data,service_owners";

        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testFullTextAfterSubqueryMatchesTruncatedUnionAllSourceMessage() {
        String query = "from (from all_types_short_as_long | enrich languages_policy on wildcard "
            + "| dissect language_name \"%{a} %{b}\"),countries_bbox,(from dense_vector_arithmetic | keep id) "
            + "| where match_phrase(registered_domain, \"test data\")";
        // The UnionAll source text in the verifier message is truncated to Node.TO_STRING_MAX_WIDTH chars + "...",
        // so it can be cut off mid-branch, before the comma separating the union branches.
        String error = "verification_exception: line 1:1800: [MATCH_PHRASE] function cannot be used after "
            + "(from all_types_short_as_long | enrich languages_policy on wildcard | dissect language_name \"%{HkOuTBPphONE} %...";

        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testFullTextAfterSubqueryRequiresKnownErrorShape() {
        String query = "FROM all_types, (FROM colors | MV_EXPAND hex_code) | WHERE match_phrase(hex_code, \"world search\")";
        String error = "verification_exception: line 1:973: [MATCH_PHRASE] function cannot be used after field "
            + "with details (from an unrelated diagnostic)";

        assertFalse(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testFullTextAfterSubqueryMatchesLookupMessage() {
        String query = "FROM logs, (FROM messages | LOOKUP JOIN message_types_lookup ON message) | WHERE qstr(\"text:hello\")";
        String error = "verification_exception: line 1:34: [QSTR] function cannot be used after LOOKUP";

        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testFullTextAfterSubqueryMatchesDedupMessage() {
        String query = "FROM employees, (FROM employees | DEDUP first_name) | WHERE first_name : \"world\"";
        String error = "verification_exception: line 1:18: [:] operator cannot be used after DEDUP";

        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testFullTextAfterSubqueryRequiresSubqueryInQuery() {
        String query = "FROM logs | LOOKUP JOIN message_types_lookup ON message | WHERE qstr(\"text:hello\")";
        String error = "verification_exception: line 1:34: [QSTR] function cannot be used after LOOKUP";

        assertFalse(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testMatchOptionsOnNonIndexMappedFieldIsAllowed() {
        String error = "Options are not supported for [MATCH] function call on non-index-mapped field [message]";
        List<Column> schema = List.of(new Column("message", "keyword", List.of(), false));

        assertTrue(GenerativeRestTest.isFieldFullTextError(error, schema));
    }

    public void testMatchOptionsOnIndexMappedFieldIsNotAllowed() {
        String error = "Options are not supported for [MATCH] function call on non-index-mapped field [message]";
        List<Column> schema = List.of(new Column("message", "keyword", List.of(), true));

        assertFalse(GenerativeRestTest.isFieldFullTextError(error, schema));
    }

    public void testMatchOptionsOnNonIndexMappedNonTextFieldIsAllowed() {
        String error = "Options are not supported for [MATCH] function call on non-index-mapped, non-TEXT field [message]";
        List<Column> schema = List.of(new Column("message", "keyword", List.of(), false));

        assertTrue(GenerativeRestTest.isFieldFullTextError(error, schema));
    }

    public void testMatchUnsupportedOptionOnNonIndexMappedNonTextFieldIsAllowed() {
        String error = "[operator] option is not supported for [MATCH] on non-index-mapped, non-TEXT field [message]";
        List<Column> schema = List.of(new Column("message", "keyword", List.of(), false));

        assertTrue(GenerativeRestTest.isFieldFullTextError(error, schema));
    }

    public void testMatchUnsupportedOptionOnIndexMappedNonTextFieldIsNotAllowed() {
        String error = "[operator] option is not supported for [MATCH] on non-index-mapped, non-TEXT field [message]";
        List<Column> schema = List.of(new Column("message", "keyword", List.of(), true));

        assertFalse(GenerativeRestTest.isFieldFullTextError(error, schema));
    }

    public void testMatchPhraseOptionsOnNonIndexMappedFieldIsAllowed() {
        String error = "Options are not supported for [MATCH_PHRASE] function call on non-index-mapped field [message]";
        List<Column> schema = List.of(new Column("message", "keyword", List.of(), false));

        assertTrue(GenerativeRestTest.isFieldFullTextError(error, schema));
    }

    public void testMatchPhraseOptionsOnNonIndexMappedNonTextFieldIsAllowed() {
        String error = "Options are not supported for [MATCH_PHRASE] function call on non-index-mapped, non-TEXT field [message]";
        List<Column> schema = List.of(new Column("message", "keyword", List.of(), false));

        assertTrue(GenerativeRestTest.isFieldFullTextError(error, schema));
    }

    public void testMatchPhraseOptionsOnIndexMappedFieldIsNotAllowed() {
        String error = "Options are not supported for [MATCH_PHRASE] function call on non-index-mapped field [message]";
        List<Column> schema = List.of(new Column("message", "keyword", List.of(), true));

        assertFalse(GenerativeRestTest.isFieldFullTextError(error, schema));
    }

    public void testFullTextAfterSubqueryMatchesSortMessage() {
        String query = "FROM (FROM languages | SORT language_name | LIMIT 5), alerts | WHERE kql(\"language_name: English\")";
        String error = "verification_exception: line 1:36: [KQL] function cannot be used after SORT";
        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testFullTextAfterSubqueryMatchesSortAndLimitMessage() {
        String query = "FROM (FROM languages | SORT language_name | LIMIT 5), alerts | WHERE kql(\"language_name: English\")";
        String error = "verification_exception: line 1:36: [KQL] function cannot be used after SORT and LIMIT";
        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
        assertTrue(
            GenerativeRestTest.isFullTextAfterSubqueryInFromBug(
                "verification_exception: line 1:80: [:] operator cannot be used after SORT and LIMIT",
                query
            )
        );
        assertTrue(
            GenerativeRestTest.isFullTextAfterSubqueryInFromBug(
                "verification_exception: line 1:80: [MATCH] function cannot be used after SORT and LIMIT",
                query
            )
        );
        assertTrue(
            GenerativeRestTest.isFullTextAfterSubqueryInFromBug(
                "verification_exception: line 1:80: [MATCH_PHRASE] function cannot be used after SORT and LIMIT",
                query
            )
        );
    }

    public void testFullTextAfterSortRequiresSubqueryInQuery() {
        String query = "FROM languages | SORT language_name | LIMIT 5 | WHERE kql(\"language_name: English\")";
        String error = "verification_exception: line 1:36: [KQL] function cannot be used after SORT";
        assertFalse(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testQstrAfterSubqueryRenameIsTolerated() {
        // Real GenerativeIT {feature:SUBQUERIES} failure: the subquery ends with a RENAME, which the flattened plan
        // pushes ahead of the outer QSTR. RENAME is not one of FROM/WHERE/SORT, so QSTR is rejected.
        String query = "from (from employees_gender_text | limit 808 | rename `os.version` AS v) | where qstr(\"os.name:world\")";
        String error = "verification_exception: line 1:481: [QSTR] function cannot be used after RENAME";
        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testKqlAfterSubqueryReportsFromIsTolerated() {
        // KQL/QSTR after a multi-source FROM whose subquery branch has extra commands. After opt the
        // Filter can sit above a node whose source is the FROM command, so the verifier says "after FROM".
        String query = "from (from hash_algorithms | dissect algorithm \"%{algorithm} %{algorithm}\" "
            + "| ip_location geo = algorithm | DEDUP),k8s-downs* | where kql(\"world\")";
        String error = "verification_exception: line 1:64: [KQL] function cannot be used after FROM";
        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
        String errorWithSubquerySource = "verification_exception: line 1:64: [KQL] function cannot be used after "
            + "FROM (from hash_algorithms | dissect algorithm \"%{algorithm} %{algorithm}\" "
            + "| ip_location geo = algorithm | DEDUP),k8s-downs*";
        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(errorWithSubquerySource, query));
    }

    public void testKqlAfterFromRequiresSubqueryInQuery() {
        String query = "FROM languages | WHERE kql(\"language_name: English\")";
        String error = "verification_exception: line 1:18: [KQL] function cannot be used after FROM";
        assertFalse(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testKqlAfterSubqueryEvalIsTolerated() {
        String query = "FROM books, (FROM books | EVAL title2 = concat(title, \"x\")) | WHERE kql(\"title2: world\")";
        String error = "verification_exception: line 1:64: [KQL] function cannot be used after EVAL";
        assertTrue(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testQstrAfterRenameRequiresSubqueryInQuery() {
        String query = "FROM employees | RENAME first_name AS fn | WHERE qstr(\"fn:world\")";
        String error = "verification_exception: line 1:44: [QSTR] function cannot be used after RENAME";
        assertFalse(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testMatchAfterSubqueryRenameIsNotToleratedByQstrKqlBranch() {
        // The broadened branch is scoped to QSTR/KQL only: RENAME is legal before MATCH/MatchPhrase, so a MATCH error
        // naming RENAME is not a known bug and must not be tolerated here.
        String query = "FROM books, (FROM books | RENAME title AS title2) | WHERE match(title2, \"world\")";
        String error = "verification_exception: line 1:64: [MATCH] function cannot be used after RENAME";
        assertFalse(GenerativeRestTest.isFullTextAfterSubqueryInFromBug(error, query));
    }

    public void testClientTimeoutIsAllowedInEveryLocale() {
        // The REST client formats this message with String.format("%,d ...") in the default locale.
        for (Locale locale : Locale.getAvailableLocales()) {
            String error = String.format(locale, "%,d milliseconds timeout on connection http-outgoing-0 [ACTIVE]", 60_000);
            assertTrue(locale + ": " + error, GenerativeRestTest.isAllowedError(error));
        }
    }

    /**
     * {@code FILLNULL ON *} fills every column except the ones whose name starts with an underscore, turning the filled
     * ones into reference attributes. {@code updateIndexMapped} must therefore clear the {@code indexMapped} flag of an
     * ordinary column while leaving an underscore column's previous flag alone - not take the flag from the response
     * schema, where every column is marked mapped. Otherwise a derived {@code _foo} would be classed as mapped and the
     * generator could emit {@code MATCH} options that are invalid for it.
     */
    public void testFillNullAllFieldsUpdatesIndexMappedForUnderscoreColumns() {
        GenerativeRestTest harness = new GenerativeRestTest() {
            @Override
            protected boolean supportsSourceFieldMapping() {
                return false;
            }
        };
        List<Column> previousSchema = List.of(
            new Column("name", "keyword", List.of(), true),              // ordinary mapped column
            new Column("_mapped_keyword", "keyword", List.of(), true),   // mapped underscore column, not a metadata name
            new Column("_index", "keyword", List.of(), true),            // already-mapped underscore column (metadata)
            new Column("_foo", "keyword", List.of(), false)              // derived underscore column (e.g. a rename), unmapped
        );
        // The schema rebuilt from a query response marks every column mapped, so the flags must come from previousSchema.
        List<Column> responseSchema = List.of(
            new Column("name", "keyword", List.of(), true),
            new Column("_mapped_keyword", "keyword", List.of(), true),
            new Column("_index", "keyword", List.of(), true),
            new Column("_foo", "keyword", List.of(), true)
        );
        CommandGenerator.CommandDescription fillNullAllFields = new CommandGenerator.CommandDescription(
            FillNullGenerator.FILL_NULL,
            FillNullGenerator.INSTANCE,
            "| FILLNULL DEFAULT ON *",
            Map.of(FillNullGenerator.ALL_FIELDS, Boolean.TRUE)
        );

        Map<String, Boolean> mapped = harness.updateIndexMapped(responseSchema, previousSchema, fillNullAllFields)
            .stream()
            .collect(Collectors.toMap(Column::name, Column::indexMapped));

        assertFalse("ordinary filled column is cleared", mapped.get("name"));
        assertTrue("mapped non-metadata underscore column stays mapped", mapped.get("_mapped_keyword"));
        assertTrue("already-mapped underscore metadata column stays mapped", mapped.get("_index"));
        assertFalse("derived underscore column stays non-mapped", mapped.get("_foo"));
    }

    public void testFullTextAfterSubqueryJoinExcludesShadowedFieldsButKeepsLeftKey() {
        GenerativeRestTest harness = new GenerativeRestTest() {
            @Override
            protected boolean supportsSourceFieldMapping() {
                return false;
            }
        };
        var from = new CommandGenerator.CommandDescription("from", FromGenerator.INSTANCE, "FROM logs", Map.of());
        var join = new CommandGenerator.CommandDescription(
            SubqueryJoinGenerator.SUBQUERY_JOIN,
            SubqueryJoinGenerator.INSTANCE,
            " | JOIN hosts ON id",
            Map.of(SubqueryJoinGenerator.RIGHT_COLUMNS, List.of("name"))
        );
        var columns = List.of(new Column("id", "keyword", List.of()), new Column("name", "keyword", List.of()));
        var mapped = harness.updateIndexMapped(columns, columns, join);
        assertTrue(mapped.getFirst().indexMapped());
        assertFalse(mapped.getLast().indexMapped());
        assertNull(FullTextFunctionGenerator.fullTextFunction(List.of(mapped.getLast()), List.of(from, join)));
        assertNotNull(FullTextFunctionGenerator.fullTextFunction(mapped, List.of(from, join)));
    }

    /**
     * https://github.com/elastic/elasticsearch/issues/170923 adds {@code attributes.host}, which the query names, to the right side
     * too. There it replaces the left column of the same name and comes after the right side's {@code attributes}, though it isn't
     * one of the right columns. A full-text function on it is rejected, so it must not stay mapped.
     */
    public void testSubqueryJoinMarksASubFieldAddedToTheRightSideAsCreated() {
        GenerativeRestTest harness = new GenerativeRestTest() {
            @Override
            protected boolean supportsSourceFieldMapping() {
                return false;
            }
        };
        var from = new CommandGenerator.CommandDescription("from", FromGenerator.INSTANCE, "FROM flattened_paths_mapped", Map.of());
        var join = new CommandGenerator.CommandDescription(
            SubqueryJoinGenerator.SUBQUERY_JOIN,
            SubqueryJoinGenerator.INSTANCE,
            " | JOIN flattened_paths_mapped ON id",
            Map.of(
                SubqueryJoinGenerator.RIGHT_COLUMNS,
                List.of("attributes"),
                SubqueryJoinGenerator.FLATTENED_FIELDS,
                List.of("attributes")
            )
        );
        var previous = List.of(new Column("id", "keyword", List.of()), new Column("attributes.host", "keyword", List.of()));
        var response = List.of(
            new Column("id", "keyword", List.of()),
            new Column("attributes", "flattened", List.of()),
            new Column("attributes.host", "keyword", List.of())
        );
        var mapped = harness.updateIndexMapped(response, previous, join);
        assertTrue(mapped.get(0).indexMapped());
        assertFalse(mapped.get(1).indexMapped());
        assertFalse(mapped.get(2).indexMapped());
        assertNull(FullTextFunctionGenerator.fullTextFunction(List.of(mapped.get(2)), List.of(from, join)));
    }

    /**
     * The right side returns only its key, so it has no right columns. https://github.com/elastic/elasticsearch/issues/170923
     * still adds {@code attributes.host}, which the query names, to the right side, where it replaces the left column of the same
     * name. That column was already last, so the order doesn't change, but a full-text function on it is rejected.
     */
    public void testSubqueryJoinWithoutRightColumnsMarksASubFieldAddedToTheRightSideAsCreated() {
        GenerativeRestTest harness = new GenerativeRestTest() {
            @Override
            protected boolean supportsSourceFieldMapping() {
                return false;
            }
        };
        var from = new CommandGenerator.CommandDescription(
            "from",
            FromGenerator.INSTANCE,
            "FROM flattened_paths_keyword, flattened_paths_mapped",
            Map.of()
        );
        var join = new CommandGenerator.CommandDescription(
            SubqueryJoinGenerator.SUBQUERY_JOIN,
            SubqueryJoinGenerator.INSTANCE,
            " | JOIN (FROM flattened_paths_mapped | KEEP id | LIMIT 100) ON id",
            Map.of(SubqueryJoinGenerator.RIGHT_COLUMNS, List.of(), SubqueryJoinGenerator.FLATTENED_FIELDS, List.of("attributes"))
        );
        var columns = List.of(new Column("id", "keyword", List.of()), new Column("attributes.host", "keyword", List.of()));
        var mapped = harness.updateIndexMapped(columns, columns, join);
        assertTrue(mapped.get(0).indexMapped());
        assertFalse(mapped.get(1).indexMapped());
        assertNull(FullTextFunctionGenerator.fullTextFunction(List.of(mapped.get(1)), List.of(from, join)));
        assertNotNull(FullTextFunctionGenerator.fullTextFunction(List.of(mapped.get(0)), List.of(from, join)));
    }

    private static String noMatches(String query, String pattern) {
        return "line 1:" + (query.indexOf(pattern) + 1) + ": No matches found for pattern [" + pattern + "]";
    }

    private static final String NAMED_AFTER_KEEP_QUERY = "SET unmapped_fields=\"load_all\";SET approximation=null;"
        + "from distances*,k8s_nonexistent | enrich languages_policy on cluster | keep event_city, *p, `event_city`, event_city_boundary "
        + "| rename network.eth0.up AS FeXjbRwDdext "
        + "| drop `event_city`, `_unmapped_fields`, FeXjbRwDdext, `event_city_boundary`, `@timestamp`";

    private static final List<Column> LOAD_ALL_SCHEMA = List.of(
        new Column("event_city", "keyword", List.of()),
        new Column("_unmapped_fields", DataType.SOURCE.outputType(), List.of())
    );

    public void testUnmappedFieldsColumnNamedAfterKeepIsAllowed() {
        String error = "verification_exception: Found 1 problem\nline 1:243: Unknown column [_unmapped_fields]";
        assertTrue(allowsUnknownUnmappedFields(error, NAMED_AFTER_KEEP_QUERY));
    }

    public void testUnmappedFieldsColumnNamedAfterKeepInCborBodyIsAllowed() {
        String error = "eerror jroot_cause dtypevverification_exceptionfreasonx=Found 1 problem\n"
            + "line 1:243: Unknown column [_unmapped_fields]kstack_tracey?org.elasticsearch.xpack.esql.VerificationException: "
            + "Found 1 problem\nline 1:243: Unknown column [_unmapped_fields]\n"
            + "\tat org.elasticsearch.xpack.esql.analysis.Analyzer.verify(Analyzer.java:393)\n"
            + "\tat org.elasticsearch.xpack.esql.analysis.Analyzer.analyze(Analyzer.java:384)";
        assertTrue(allowsUnknownUnmappedFields(error, NAMED_AFTER_KEEP_QUERY));
    }

    public void testUnmappedFieldsColumnNamedWithoutTheLoadAllColumnInTheSchemaIsNotAllowed() {
        String error = "line 1:243: Unknown column [_unmapped_fields]";
        assertFalse(GenerativeRestTest.isUnknownNamedUnmappedFieldsColumn(error, NAMED_AFTER_KEEP_QUERY, List.of()));
        List<Column> renamed = List.of(new Column("_unmapped_fields", "integer", List.of()));
        assertFalse(GenerativeRestTest.isUnknownNamedUnmappedFieldsColumn(error, NAMED_AFTER_KEEP_QUERY, renamed));
    }

    public void testUnquotedUnmappedFieldsColumnNamedAfterKeepIsAllowed() {
        String query = "SET unmapped_fields=\"load_all\";FROM employees | DROP *name, gender, salary*, *h*, j*, lang* | KEEP e* "
            + "| DROP _unmapped_fields";
        assertTrue(allowsUnknownUnmappedFields(unknownColumn(query, "_unmapped_fields"), query));
    }

    public void testUnmappedFieldsColumnKeptByNameAfterKeepIsAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_*, first_name* | keep emp_no, `_unmapped_fields`";
        assertTrue(allowsUnknownUnmappedFields(unknownColumn(query, "`_unmapped_fields`"), query));
    }

    public void testUnmappedFieldsColumnNamedAfterCoveringDropIsAllowed() {
        for (String drop : List.of("drop *s", "drop `name`, _unmapped_fiel*", "drop `_unmapped_`*")) {
            String query = "SET unmapped_fields=\"load_all\";from apps* | " + drop + " | drop _unmapped_fields";
            assertTrue(query, allowsUnknownUnmappedFields(unknownColumn(query, "_unmapped_fields"), query));
        }
    }

    public void testUnmappedFieldsColumnNamedAfterItWasRenamedAwayIsAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from dense_vector_text "
            + "| rename `text_field` AS `_unmapped_fields`, `_unmapped_fields` AS CfwuVptDvxZY "
            + "| rename _unmapped_fields AS `aTLYegNM`, CfwuVptDvxZY AS KfkUczACS";
        String error = "verification_exception: Found 1 problem\nline 1:144: Unknown column [_unmapped_fields]";
        assertTrue(allowsUnknownUnmappedFields(error, query));
        for (String rename : List.of(
            "rename emp_no AS _unmapped_fields, _unmapped_fields AS x",
            "rename emp_no AS a, _unmapped_fields AS b | rename a AS c"
        )) {
            String chained = "SET unmapped_fields=\"load_all\";from employees | " + rename + " | drop _unmapped_fields";
            assertTrue(chained, allowsUnknownUnmappedFields(unknownColumn(chained, "_unmapped_fields"), chained));
        }
    }

    public void testUnmappedFieldsColumnNamedAfterARenameThatDoesNotRemoveItIsNotAllowed() {
        for (String rename : List.of(
            "rename emp_no AS _unmapped_fields",
            "rename _unmapped_fields AS _unmapped_fields",
            "rename `_unmapped_fields` AS `_unmapped_fields`"
        )) {
            String query = "SET unmapped_fields=\"load_all\";from employees | " + rename + " | drop _unmapped_fields";
            assertFalse(query, allowsUnknownUnmappedFields(unknownColumn(query, "_unmapped_fields"), query));
        }
    }

    public void testUnmappedFieldsColumnRecreatedEarlierInTheSameRenameIsNotAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_* "
            + "| rename emp_no AS _unmapped_fields, _unmapped_fields AS x";
        assertFalse(allowsUnknownUnmappedFields(unknownColumn(query, "_unmapped_fields"), query));
    }

    public void testUnmappedFieldsColumnNamedWithSuggestionIsAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_* | where `_unmapped_fields` is null";
        assertTrue(allowsUnknownUnmappedFields(unknownColumn(query, "`_unmapped_fields`") + ", did you mean [emp_no]?", query));
    }

    public void testUnmappedFieldsColumnNamedInAFunctionAfterKeepIsAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_no* "
            + "| eval l = length(to_string(emp_no)) + length(_unmapped_fields)";
        assertTrue(allowsUnknownUnmappedFields(unknownColumn(query, "_unmapped_fields"), query));
    }

    public void testUnmappedFieldsColumnNamedAfterKeepBeforeForkIsAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_* | fork (where true) (where true) "
            + "| drop _unmapped_fields";
        assertTrue(allowsUnknownUnmappedFields(unknownColumn(query, "_unmapped_fields"), query));
    }

    public void testUnmappedFieldsColumnNamedInAForkBranchAfterKeepIsAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_* | fork (where _unmapped_fields is null) (where true)";
        assertTrue(allowsUnknownUnmappedFields(unknownColumn(query, "_unmapped_fields"), query));
    }

    public void testUnmappedFieldsColumnNamedInAForkBranchAfterASiblingKeepIsNotAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | fork (where true | keep emp_no) (where _unmapped_fields is null)";
        assertFalse(allowsUnknownUnmappedFields(unknownColumn(query, "_unmapped_fields"), query));
        String nested = "SET unmapped_fields=\"load_all\";from employees | fork (where abs(emp_no) > 0 | keep emp_no) (where true) "
            + "| drop _unmapped_fields";
        assertFalse(allowsUnknownUnmappedFields(unknownColumn(nested, "_unmapped_fields"), nested));
    }

    public void testUnmappedFieldsColumnNamedWithoutAnEarlierRemovalIsNotAllowed() {
        for (String pipeline : List.of(
            "from employees | drop _unmapped_fields",
            "from employees | where _unmapped_fields is null",
            "from employees | where length(_unmapped_fields) > 0",
            "from employees | eval y = _unmapped_fields",
            "from employees | keep * | drop _unmapped_fields",
            "from employees | keep emp_no, _unmapped_f* | drop _unmapped_fields",
            "from employees | keep `_unmapped_fields`, emp_no | drop _unmapped_fields",
            "from employees | drop emp_*, `first_name` | drop _unmapped_fields",
            "from employees | eval x = \"| keep emp_no\" | drop _unmapped_fields",
            "from employees | fork (where true | drop _unmapped_fi*) (where true) | drop _unmapped_fields",
            "from employees | fork (where true | keep emp_no) (where true) | drop _unmapped_fields"
        )) {
            String query = "SET unmapped_fields=\"load_all\";" + pipeline;
            assertFalse(query, allowsUnknownUnmappedFields(unknownColumn(query, "_unmapped_fields"), query));
        }
    }

    public void testUnmappedFieldsColumnNamedTwiceWithOnlyOneEarlierRemovalIsNotAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | eval y = _unmapped_fields | keep emp_no | drop _unmapped_fields";
        String first = "line 1:" + (query.indexOf("_unmapped_fields") + 1) + ": Unknown column [_unmapped_fields]";
        String error = "Found 2 problems\n" + first + "\n" + unknownColumn(query, "_unmapped_fields");
        assertFalse(allowsUnknownUnmappedFields(error, query));
    }

    public void testUnmappedFieldsColumnNamedWithoutLoadAllIsNotAllowed() {
        for (String prefix : List.of("", "SET unmapped_fields=\"load\";", "SET unmapped_fields=\"nullify\";")) {
            String query = prefix + "from employees | keep emp_no | drop _unmapped_fields";
            assertFalse(query, allowsUnknownUnmappedFields(unknownColumn(query, "_unmapped_fields"), query));
        }
        String overridden = "SET unmapped_fields=\"load_all\";SET unmapped_fields=\"load\";from employees | keep emp_no "
            + "| drop _unmapped_fields";
        assertFalse(allowsUnknownUnmappedFields(unknownColumn(overridden, "_unmapped_fields"), overridden));
    }

    public void testUnmappedFieldsColumnReportedAwayFromItsNameIsNotAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_no | drop _unmapped_fields";
        assertFalse(allowsUnknownUnmappedFields(unknownColumn(query, "emp_no", "_unmapped_fields"), query));
    }

    public void testUnmappedFieldsColumnInsideALongerNameIsNotAllowed() {
        for (String mention : List.of("_unmapped_fields*", "_unmapped_fields_x", "_unmapped_fields.x", "`_unmapped_fields`*")) {
            String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_no | drop " + mention;
            assertFalse(mention, allowsUnknownUnmappedFields(unknownColumn(query, mention), query));
        }
    }

    public void testUnmappedFieldsColumnWithAnotherUnknownColumnIsNotAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_no | drop _unmapped_fields, foo";
        String error = "Found 2 problems\n" + unknownColumn(query, "_unmapped_fields") + "\n" + unknownColumn(query, "foo", "foo");
        assertFalse(allowsUnknownUnmappedFields(error, query));
    }

    public void testUnmappedFieldsColumnWithAnotherProblemIsNotAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_no, x* | drop _unmapped_fields";
        String error = "Found 2 problems\n" + unknownColumn(query, "_unmapped_fields") + "\n" + noMatches(query, "x*");
        assertFalse(allowsUnknownUnmappedFields(error, query));
    }

    public void testUnmappedFieldsColumnWithAProblemWithoutALocationIsNotAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_no | drop _unmapped_fields";
        String error = "Found 2 problems\n" + unknownColumn(query, "_unmapped_fields") + "\nline -1:-1: Unknown column [foo]";
        assertFalse(allowsUnknownUnmappedFields(error, query));
    }

    public void testUnmappedFieldsColumnWithAnInjectedUnmappedFieldIsAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_* | drop _unmapped_fields, unmapped_field_foo";
        String error = "Found 2 problems\n"
            + unknownColumn(query, "_unmapped_fields")
            + "\n"
            + unknownColumn(query, "unmapped_field_foo", "unmapped_field_foo");
        assertTrue(allowsUnknownUnmappedFields(error, query));
    }

    public void testInjectedUnmappedFieldWithoutUnmappedFieldsColumnIsNotAllowed() {
        String query = "SET unmapped_fields=\"load_all\";from employees | keep emp_no | drop unmapped_field_foo";
        assertFalse(allowsUnknownUnmappedFields(unknownColumn(query, "unmapped_field_foo", "unmapped_field_foo"), query));
    }

    private static boolean allowsUnknownUnmappedFields(String error, String query) {
        return GenerativeRestTest.isUnknownNamedUnmappedFieldsColumn(error, query, LOAD_ALL_SCHEMA);
    }

    private static String unknownColumn(String query, String mention) {
        return unknownColumn(query, mention, "_unmapped_fields");
    }

    private static String unknownColumn(String query, String mention, String column) {
        return "line 1:" + (query.lastIndexOf(mention) + 1) + ": Unknown column [" + column + "]";
    }

    public void testEqlUnconvertibleFieldTypeIsAllowedUnderTheEqlFeature() {
        assertTrue(allowsEqlFieldTypeError(Set.of(GenerativeFeature.EQL), "cartesian_point"));
        assertTrue(allowsEqlFieldTypeError(Set.of(GenerativeFeature.EQL), "date_nanos"));
        assertTrue(allowsEqlFieldTypeError(Set.of(GenerativeFeature.EQL), "double_range"));
    }

    public void testEqlConvertibleFieldTypeIsNotAllowed() {
        for (DataType type : EqlRelation.CONVERTIBLE_TYPES) {
            assertFalse(type.typeName(), allowsEqlFieldTypeError(Set.of(GenerativeFeature.EQL), type.typeName()));
        }
    }

    public void testEqlUnconvertibleFieldTypeIsNotAllowedWithoutTheEqlFeature() {
        assertFalse(allowsEqlFieldTypeError(Set.of(), "cartesian_point"));
    }

    private static boolean allowsEqlFieldTypeError(Set<GenerativeFeature> features, String type) {
        String query = "EQL k8s \"any where true\" | KEEP event_location";
        String error = "Found 1 problem\nline 1:33: EQL command does not yet support [" + type + "] fields";
        return runner(features).isAllowedFailure(
            new QueryExecuted(query, 0, null, null, new RuntimeException(error)),
            List.of(),
            List.of()
        );
    }

    private static GenerativeRestTest runner(Set<GenerativeFeature> features) {
        return new GenerativeRestTest() {
            @Override
            protected boolean supportsSourceFieldMapping() {
                throw new AssertionError("no cluster is started for these tests");
            }

            @Override
            protected Set<GenerativeFeature> enabledFeatures() {
                return features;
            }
        };
    }

    // Tolerance for a HIGHLIGHT without ON that misses fields, https://github.com/elastic/elasticsearch/issues/171764

    private static final String HIGHLIGHT_NO_FIELDS = "HIGHLIGHT found no text or keyword fields to highlight; add an explicit ON clause";
    private static final String HIGHLIGHT_FIELD_NOT_SEARCHABLE = "Invalid query [kql(\"host.name: data\")] in HIGHLIGHT: "
        + "failed to create query: field [host.name] is not one of the searchable fields [language_name, details]";
    private static final String HIGHLIGHT_NO_ON = " | HIGHLIGHT kql(\"host.name: data\") | keep highlight_id";

    public void testHighlightNoOnAfterSubqueryWithStatsIsAllowed() {
        String query = "from (from a | stats c = count() by x), b" + HIGHLIGHT_NO_ON;
        assertTrue(allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
        assertTrue(allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));
    }

    public void testHighlightNoOnAfterSubqueryWithKeepIsAllowed() {
        // The parentheses and the quoted one inside the subquery must not end it early
        String query = "from (from a | eval y = concat(x, \")\") | keep y), b" + HIGHLIGHT_NO_ON;
        assertTrue(allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
        assertTrue(allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));
    }

    public void testHighlightNoOnAfterStatsAndLookupJoinIsAllowed() {
        String query = "row a = 1 | stats c = count(*) | rename c as k | lookup join lu on k" + HIGHLIGHT_NO_ON;
        assertTrue(allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
        assertTrue(allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));
    }

    public void testHighlightNoOnDoesNotAllowOtherErrors() {
        String query = "from (from a | stats c = count() by x), b" + HIGHLIGHT_NO_ON;
        assertFalse(allowsHighlightError("Unknown column [foo]", query));
    }

    public void testHighlightNoOnAfterSubqueryWithoutKeepOrStatsIsNotAllowed() {
        String query = "from (from a | where x > 1 | inline stats c = count()), b" + HIGHLIGHT_NO_ON;
        assertFalse(allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
        assertFalse(allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));
    }

    public void testHighlightNoOnAfterLookupJoinWithoutKeepOrStatsIsNotAllowed() {
        String query = "from a | lookup join lu on k" + HIGHLIGHT_NO_ON;
        assertFalse(allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
        assertFalse(allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));
    }

    public void testHighlightNoOnWithoutSubqueryOrLookupJoinIsNotAllowed() {
        String query = "from a, b | keep x" + HIGHLIGHT_NO_ON;
        assertFalse(allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
        assertFalse(allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));
    }

    /** The failing HIGHLIGHT has an ON clause. The one without ON is inside the subquery, and is not the one that failed. */
    public void testHighlightWithOnIsNotAllowed() {
        String query = "from (from a | keep x | HIGHLIGHT \"hello\"), b | HIGHLIGHT kql(\"host.name: data\") ON details";
        assertFalse(allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
        assertFalse(allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));
    }

    public void testHighlightNoOnAfterOuterKeepOrStatsIsNotAllowed() {
        // The outer KEEP or STATS narrows all of the input of the HIGHLIGHT, so a missing field is not the bug
        for (String outer : List.of(" | keep title", " | stats c = count() by title", " | lookup join lu on k | keep title")) {
            String query = "from (from a | keep title), b" + outer + HIGHLIGHT_NO_ON;
            assertFalse(query, allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
            assertFalse(query, allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));
        }
    }

    public void testHighlightNoOnAfterOuterInlineStatsOrLookupJoinIsAllowed() {
        // Neither narrows the input: INLINE STATS keeps every column, and the LOOKUP JOIN adds fields after the KEEP
        for (String outer : List.of(" | inline stats c = count() by title", " | keep k | lookup join lu on k")) {
            String query = "from (from a | keep title), b" + outer + HIGHLIGHT_NO_ON;
            assertTrue(query, allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
            assertTrue(query, allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));
        }
    }

    public void testHighlightNoOnInsideSubqueryIsNotAllowed() {
        // The KEEP narrows all of the input of this HIGHLIGHT, so a missing field is not the bug
        String query = "from (from a | keep txt | HIGHLIGHT \"foo\"), b | keep highlight_txt";
        assertFalse(allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
        assertFalse(allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));

        // The KEEP of a sibling subquery narrows nothing of what this HIGHLIGHT reads
        query = "from (from a | keep txt), (from b | HIGHLIGHT \"foo\"), c | keep highlight_txt";
        assertFalse(allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
        assertFalse(allowsHighlightError(HIGHLIGHT_FIELD_NOT_SEARCHABLE, query));
    }

    public void testHighlightNoOnInsideSubqueryAfterNestedSubqueryIsAllowed() {
        String query = "from (from (from a | stats c = count() by x), b | HIGHLIGHT \"foo\"), c | keep highlight_txt";
        assertTrue(allowsHighlightError(HIGHLIGHT_NO_FIELDS, query));
    }

    public void testHighlightNoOnErrorIsAllowedForSubqueryTestsOnly() {
        String query = "row a = 1 | stats c = count(*) | rename c as k | lookup join lu on k" + HIGHLIGHT_NO_ON;
        String error = "Found 1 problem\nline 1:" + (query.lastIndexOf("HIGHLIGHT") + 1) + ": " + HIGHLIGHT_NO_FIELDS;
        QueryExecuted failed = new QueryExecuted(query, 0, null, null, new RuntimeException(error));

        assertTrue(runner(Set.of(GenerativeFeature.SUBQUERIES)).isAllowedFailure(failed, List.of(), List.of()));
        assertFalse(runner(Set.of()).isAllowedFailure(failed, List.of(), List.of()));
        assertFalse(runner(Set.of(GenerativeFeature.EQL)).isAllowedFailure(failed, List.of(), List.of()));
    }

    /** Whether the rule allows the error, reported at the position of the last HIGHLIGHT of the query. */
    private static boolean allowsHighlightError(String error, String query) {
        String message = "Found 1 problem\nline 1:" + (query.lastIndexOf("HIGHLIGHT") + 1) + ": " + error;
        return GenerativeRestTest.isHighlightNoOnFieldPruningBug(message, query);
    }

    // Same bug with unmapped_fields="nullify": the highlight_* columns are typed null instead of missing

    private static final String NULLIFY = "SET unmapped_fields=\"nullify\";";
    private static final String HIGHLIGHT_ON_NULL = "HIGHLIGHT ON field [highlight_txt] must be [text] or [keyword], found [null]";

    private static boolean allowsHighlightOnNullError(String query) {
        String message = "Found 1 problem\nline 1:" + (query.lastIndexOf("ON highlight_txt") + 4) + ": " + HIGHLIGHT_ON_NULL;
        return GenerativeRestTest.isHighlightOnFieldLostToPruningBug(message, query);
    }

    public void testHighlightOnFieldLostToPruningIsAllowed() {
        String query = NULLIFY
            + "from (from a | keep txt), b | HIGHLIGHT \"foo\" | HIGHLIGHT \"bar\" ON highlight_txt | keep highlight_txt";
        assertTrue(allowsHighlightOnNullError(query));
        // The field may be renamed on the way
        query = NULLIFY
            + "from (from a | stats c = count() by x), b | HIGHLIGHT \"foo\" | rename highlight_txt as r"
            + " | HIGHLIGHT \"bar\" ON highlight_txt | keep highlight_txt";
        assertTrue(allowsHighlightOnNullError(query));
    }

    public void testHighlightOnFieldLostToPruningNeedsTheKnownShape() {
        // Not nullify
        String query = "from (from a | keep txt), b | HIGHLIGHT \"foo\" | HIGHLIGHT \"bar\" ON highlight_txt | keep highlight_txt";
        assertFalse(allowsHighlightOnNullError(query));
        // The earlier HIGHLIGHT has an ON, so it loses nothing
        query = NULLIFY
            + "from (from a | keep txt), b | HIGHLIGHT \"foo\" ON txt | HIGHLIGHT \"bar\" ON highlight_txt | keep highlight_txt";
        assertFalse(allowsHighlightOnNullError(query));
        // Nothing narrows the input of the earlier HIGHLIGHT
        query = NULLIFY + "from (from a | where x > 1), b | HIGHLIGHT \"foo\" | HIGHLIGHT \"bar\" ON highlight_txt | keep highlight_txt";
        assertFalse(allowsHighlightOnNullError(query));
        // No earlier HIGHLIGHT at all
        query = NULLIFY + "from (from a | keep txt), b | HIGHLIGHT \"bar\" ON highlight_txt | keep highlight_txt";
        assertFalse(allowsHighlightOnNullError(query));
    }

    public void testHighlightOnFieldLostToPruningDoesNotAllowOtherProblems() {
        String query = NULLIFY
            + "from (from a | keep txt), b | HIGHLIGHT \"foo\" | HIGHLIGHT \"bar\" ON highlight_txt | keep highlight_txt";
        int at = query.lastIndexOf("ON highlight_txt") + 4;
        String message = "Found 2 problems\nline 1:" + at + ": " + HIGHLIGHT_ON_NULL + "\nline 1:5: Unknown column [foo]";
        assertFalse(GenerativeRestTest.isHighlightOnFieldLostToPruningBug(message, query));
        assertFalse(GenerativeRestTest.isHighlightOnFieldLostToPruningBug("Unknown column [foo]", query));
    }

    public void testHighlightOnFieldLostToPruningIsAllowedForSubqueryTestsOnly() {
        String query = NULLIFY
            + "from (from a | keep txt), b | HIGHLIGHT \"foo\" | HIGHLIGHT \"bar\" ON highlight_txt | keep highlight_txt";
        String error = "Found 1 problem\nline 1:" + (query.lastIndexOf("ON highlight_txt") + 4) + ": " + HIGHLIGHT_ON_NULL;
        QueryExecuted failed = new QueryExecuted(query, 0, null, null, new RuntimeException(error));
        assertTrue(runner(Set.of(GenerativeFeature.SUBQUERIES)).isAllowedFailure(failed, List.of(), List.of()));
        assertFalse(runner(Set.of()).isAllowedFailure(failed, List.of(), List.of()));
    }

    public void testSearchOfMergedTextColumnIsAllowedForSubqueryTestsOnly() {
        String query = "from (from a | keep txt), b | where match_phrase(txt, \"fox search\")";
        String error = "Found 1 problem\nline 1:36: [MATCH_PHRASE] function cannot search column [txt] after subqueries in FROM: "
            + "the merged column is not index-backed, so its values are analyzed with the [standard] analyzer rather than the "
            + "analyzer mapped for [txt]. Search [txt] in the subqueries instead.";
        QueryExecuted failed = new QueryExecuted(query, 0, null, null, new RuntimeException(error));

        assertTrue(runner(Set.of(GenerativeFeature.SUBQUERIES)).isAllowedFailure(failed, List.of(), List.of()));
        assertFalse(runner(Set.of()).isAllowedFailure(failed, List.of(), List.of()));
    }

    // Column order check: a subquery column that is a subfield of a flattened column moves next to its parent once a command names it

    private static final List<Column> COLUMNS_BEFORE = columns(
        "attributes:flattened",
        "resource:keyword",
        "attributes.host:keyword",
        "id:keyword"
    );
    private static final List<Column> COLUMNS_HOST_MOVED = columns(
        "attributes:flattened",
        "attributes.host:keyword",
        "resource:keyword",
        "id:keyword"
    );

    public void testFlattenedSubfieldFromSubqueryMayMove() {
        assertTrue(sameColumns(Map.of("attributes.host", true, "id", true), COLUMNS_BEFORE, COLUMNS_HOST_MOVED));
    }

    public void testColumnOrderIsCheckedWithoutSubquery() {
        assertFalse(sameColumns(null, COLUMNS_BEFORE, COLUMNS_HOST_MOVED));
    }

    public void testColumnOrderIsCheckedWhenColumnIsNotFromSubquery() {
        assertFalse(sameColumns(Map.of("id", true), COLUMNS_BEFORE, COLUMNS_HOST_MOVED));
    }

    public void testColumnOrderIsCheckedWhenParentIsNotFlattened() {
        List<Column> before = columns("attributes:keyword", "resource:keyword", "attributes.host:keyword", "id:keyword");
        List<Column> after = columns("attributes:keyword", "attributes.host:keyword", "resource:keyword", "id:keyword");
        assertFalse(sameColumns(Map.of("attributes.host", true), before, after));
    }

    public void testColumnOrderIsCheckedForOtherColumns() {
        List<Column> after = columns("attributes:flattened", "attributes.host:keyword", "id:keyword", "resource:keyword");
        assertFalse(sameColumns(Map.of("attributes.host", true, "id", true), COLUMNS_BEFORE, after));
    }

    public void testFlattenedSubfieldMayOnlyMoveNextToItsParent() {
        List<Column> beforeParent = columns("attributes.host:keyword", "attributes:flattened", "resource:keyword", "id:keyword");
        assertFalse(sameColumns(Map.of("attributes.host", true, "id", true), COLUMNS_BEFORE, beforeParent));
        List<Column> atTheEnd = columns("attributes:flattened", "resource:keyword", "id:keyword", "attributes.host:keyword");
        assertFalse(sameColumns(Map.of("attributes.host", true, "id", true), COLUMNS_BEFORE, atTheEnd));
    }

    public void testFlattenedSubfieldMayMoveAfterItsSiblings() {
        List<Column> before = columns("attributes:flattened", "attributes.a:keyword", "resource:keyword", "attributes.host:keyword");
        List<Column> after = columns("attributes:flattened", "attributes.a:keyword", "attributes.host:keyword", "resource:keyword");
        assertTrue(sameColumns(Map.of("attributes.host", true), before, after));
    }

    /** A command that appends columns, such as URI_PARTS, accepts the same move, and only with a subquery. */
    public void testAppendedColumnsAfterFlattenedSubfieldMoves() {
        List<Column> after = new ArrayList<>(COLUMNS_HOST_MOVED);
        after.add(new Column("p.domain", "keyword", List.of()));
        assertTrue(appendedColumns(Map.of("attributes.host", true), COLUMNS_BEFORE, after));
        assertFalse(appendedColumns(null, COLUMNS_BEFORE, after));
        assertFalse(appendedColumns(Map.of("id", true), COLUMNS_BEFORE, after));
    }

    /** IP_LOCATION appends columns too, so it accepts the same move as URI_PARTS. */
    public void testIpLocationAfterFlattenedSubfieldMoves() {
        List<Column> after = new ArrayList<>(COLUMNS_HOST_MOVED);
        after.add(new Column("l.country_iso_code", "keyword", List.of()));
        assertTrue(ipLocation(Map.of("attributes.host", true), COLUMNS_BEFORE, after));
        assertFalse(ipLocation(null, COLUMNS_BEFORE, after));
    }

    private static boolean ipLocation(Map<String, Boolean> subqueryColumns, List<Column> before, List<Column> after) {
        var command = new CommandGenerator.CommandDescription(
            "ip_location",
            new IpLocationGenerator(),
            " | ip_location l = attributes.host",
            Map.of("prefix", "l", "outputFields", new LinkedHashMap<>(Map.of("country_iso_code", "keyword")))
        );
        return new IpLocationGenerator().validateOutput(from(subqueryColumns), command, before, List.of(), after, List.of()).success();
    }

    public void testColumnNamesMustMatchWhenFlattenedSubfieldMoves() {
        List<Column> after = columns("attributes:flattened", "attributes.host:keyword", "resource:keyword", "other:keyword");
        assertFalse(sameColumns(Map.of("attributes.host", true), COLUMNS_BEFORE, after));
    }

    private static final CommandGenerator.CommandDescription NAMES_HOST = command(" | where attributes.host is not null");

    private static CommandGenerator.CommandDescription command(String commandString) {
        return new CommandGenerator.CommandDescription("where", null, commandString, Map.of());
    }

    /** A move is only undone for a column the command names, and not for one it merely has a longer name than. */
    public void testFlattenedSubfieldMoveIsOnlyAcceptedWhenTheCommandNamesIt() {
        Map<String, Boolean> subquery = Map.of("attributes.host", true, "id", true);
        for (String unrelated : List.of(" | limit 10", " | where id is not null", " | where attributes.host2 is not null")) {
            assertFalse(
                unrelated,
                CommandGenerator.expectSameColumns(from(subquery), command(unrelated), COLUMNS_BEFORE, COLUMNS_HOST_MOVED).success()
            );
        }
        assertTrue(
            CommandGenerator.expectSameColumns(
                from(subquery),
                command(" | where attributes.host is not null"),
                COLUMNS_BEFORE,
                COLUMNS_HOST_MOVED
            ).success()
        );
    }

    /** Runs the column check for a query whose FROM has a subquery with the given columns, or no subquery when {@code null}. */
    private static boolean sameColumns(Map<String, Boolean> subqueryColumns, List<Column> before, List<Column> after) {
        return CommandGenerator.expectSameColumns(from(subqueryColumns), NAMES_HOST, before, after).success();
    }

    /** Like {@link #sameColumns}, for a command that appends a {@code p.domain} column. */
    private static boolean appendedColumns(Map<String, Boolean> subqueryColumns, List<Column> before, List<Column> after) {
        return CommandGenerator.validateAppendedColumns(
            from(subqueryColumns),
            NAMES_HOST,
            "URI_PARTS",
            "p",
            Map.of("domain", "keyword"),
            before,
            after
        ).success();
    }

    private static List<CommandGenerator.CommandDescription> from(Map<String, Boolean> subqueryColumns) {
        Map<String, Object> context = subqueryColumns == null ? Map.of() : Map.of(FromGenerator.SUBQUERY_COLUMNS, subqueryColumns);
        return List.of(new CommandGenerator.CommandDescription("from", null, "from a", context));
    }

    private static List<Column> columns(String... namesAndTypes) {
        return List.of(namesAndTypes).stream().map(s -> s.split(":")).map(p -> new Column(p[0], p[1], List.of())).toList();
    }

    private static final String UNKNOWN_LOOKUP_ERROR = "verification_exception: line 1:30: Unknown index [message_types_lookup]";

    public void testEmptyParquetWildcardLookupJoinAllowed() {
        assertTrue(
            GenerativeRestTest.isWildcardMatchesNoParquetDatasetLookupJoinBug(
                UNKNOWN_LOOKUP_ERROR,
                "FROM parque* | LOOKUP JOIN message_types_lookup ON message"
            )
        );
        assertTrue(
            GenerativeRestTest.isWildcardMatchesNoParquetDatasetLookupJoinBug(
                UNKNOWN_LOOKUP_ERROR,
                "FROM parque*, parquet_emp* | LOOKUP JOIN message_types_lookup ON message"
            )
        );
    }

    public void testEmptyParquetWildcardLookupJoinRejectsIndexSources() {
        // an ordinary index, and a wildcard that could match an ordinary index, must still fail the test
        assertFalse(
            GenerativeRestTest.isWildcardMatchesNoParquetDatasetLookupJoinBug(
                UNKNOWN_LOOKUP_ERROR,
                "FROM employees | LOOKUP JOIN message_types_lookup ON message"
            )
        );
        assertFalse(
            GenerativeRestTest.isWildcardMatchesNoParquetDatasetLookupJoinBug(
                UNKNOWN_LOOKUP_ERROR,
                "FROM partial* | LOOKUP JOIN message_types_lookup ON message"
            )
        );
        assertFalse(
            GenerativeRestTest.isWildcardMatchesNoParquetDatasetLookupJoinBug(
                UNKNOWN_LOOKUP_ERROR,
                "FROM parque*, employees | LOOKUP JOIN message_types_lookup ON message"
            )
        );
    }

    public void testEmptyParquetWildcardLookupJoinRejectsExactDatasetName() {
        // an exact dataset name always resolves (to the dataset), so this error would be a genuine failure
        assertFalse(
            GenerativeRestTest.isWildcardMatchesNoParquetDatasetLookupJoinBug(
                UNKNOWN_LOOKUP_ERROR,
                "FROM parquet_employees | LOOKUP JOIN message_types_lookup ON message"
            )
        );
        assertFalse(
            GenerativeRestTest.isWildcardMatchesNoParquetDatasetLookupJoinBug(
                UNKNOWN_LOOKUP_ERROR,
                "FROM parquet_employees, parq* | LOOKUP JOIN message_types_lookup ON message"
            )
        );
    }

    public void testEmptyParquetWildcardLookupJoinRequiresUnknownLookupError() {
        assertFalse(
            GenerativeRestTest.isWildcardMatchesNoParquetDatasetLookupJoinBug(
                "verification_exception: line 1:30: Unknown index [employees]",
                "FROM parque* | LOOKUP JOIN message_types_lookup ON message"
            )
        );
    }
}
