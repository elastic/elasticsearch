/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.logging.log4j.Level;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.PlanProfile;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.session.SubPlans;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.common.Strings.format;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * A query that runs in several phases lists the drivers and plans of all of them in one PROFILE response. They are labelled with
 * their phase, so a client does not have to guess where one phase ends and the next one begins.
 */
public class ProfilePhaseIT extends AbstractEsqlIntegTestCase {

    /** A constant, as {@code @TestLogging} needs; it is {@link SubPlans}'s logger. */
    private static final String SUB_PLANS_LOGGER = "org.elasticsearch.xpack.esql.session.SubPlans";

    public void testQueryWithOnePhaseHasNoPhases() {
        createIndex();
        EsqlQueryResponse.Profile profile = profile("FROM emps | SORT id | LIMIT 3");
        assertThat(profile.drivers(), not(empty()));
        for (DriverProfile driver : profile.drivers()) {
            assertThat(driver.phase(), nullValue());
            assertThat(driver.phaseKind(), nullValue());
        }
        for (PlanProfile plan : profile.plans()) {
            assertThat(plan.phase(), nullValue());
        }
    }

    /** An {@code INLINE STATS} and an {@code IN} subquery each run before the query that uses them. */
    public void testPhasesAreLabelledInTheOrderTheyRan() {
        createIndex();
        EsqlQueryResponse.Profile profile = profile("""
            FROM emps
            | INLINE STATS c = COUNT(*) BY lang
            | WHERE id IN (FROM emps | WHERE id < 5 | KEEP id)
            | INLINE STATS total = COUNT(*)
            | KEEP id, c, total
            """);
        List<String> phases = new ArrayList<>();
        for (DriverProfile driver : profile.drivers()) {
            assertThat("driver [" + driver.description() + "] has a phase", driver.phase(), not(nullValue()));
            assertThat("driver [" + driver.description() + "] says why its phase ran", driver.phaseKind(), not(nullValue()));
            if (phases.contains(driver.phase()) == false) {
                phases.add(driver.phase());
            }
        }
        for (PlanProfile plan : profile.plans()) {
            assertThat("plan [" + plan.description() + "] has a phase", plan.phase(), not(nullValue()));
        }
        // The drivers of a phase finish before the next one starts
        assertThat(phases, contains("subplan-0", "subplan-1", "subplan-2", "main"));
        assertThat(
            profile.drivers().stream().filter(d -> d.phase().equals("subplan-1")).map(DriverProfile::phaseKind).distinct().toList(),
            equalTo(List.of("semi_join"))
        );
        assertThat(
            profile.drivers().stream().filter(d -> d.phase().equals("main")).map(DriverProfile::phaseKind).distinct().toList(),
            equalTo(List.of("main"))
        );
        assertThat(profile.drivers().stream().map(DriverProfile::phaseKind).toList(), hasItem("inline_join"));
    }

    /**
     * The phases that approximation runs to find a sample probability have no holder, so they are numbered after the holders,
     * whenever they run. Here they run before the {@code INLINE STATS} whose sub-plan they sample, which keeps its holder's id.
     */
    public void testApproximationPhasesAreNumberedAfterJoinPhases() {
        assumeTrue("requires query approximation", EsqlCapabilities.Cap.APPROXIMATION_V7.isEnabled());
        assumeTrue("requires query approximation of INLINE STATS", EsqlCapabilities.Cap.APPROXIMATION_INLINE_STATS_V2.isEnabled());
        createIndex();
        EsqlQueryResponse.Profile profile = profile("""
            SET approximation=true;
            FROM emps
            | INLINE STATS total = SUM(id)
            | SORT id
            | LIMIT 3
            """);
        // Each phase with the reason it ran, in the order the phases ran
        Map<String, String> kinds = new LinkedHashMap<>();
        for (DriverProfile driver : profile.drivers()) {
            assertThat("driver [" + driver.description() + "] has a phase", driver.phase(), not(nullValue()));
            String kind = kinds.putIfAbsent(driver.phase(), driver.phaseKind());
            assertThat("phase [" + driver.phase() + "] ran for one reason", kind, anyOf(nullValue(), equalTo(driver.phaseKind())));
        }
        assertThat(kinds.get("subplan-0"), equalTo("inline_join"));
        assertThat(kinds.get("main"), equalTo("main"));
        List<String> phases = new ArrayList<>(kinds.keySet());
        assertThat(phases.getLast(), equalTo("main"));
        List<String> approximationPhases = phases.stream().filter(phase -> kinds.get(phase).equals("approximation")).toList();
        assertThat(approximationPhases, not(empty()));
        // Numbered from the first id that no holder has, in the order they ran
        for (int i = 0; i < approximationPhases.size(); i++) {
            assertThat(approximationPhases.get(i), equalTo("subplan-" + (i + 1)));
        }
        assertThat(phases.indexOf(approximationPhases.getLast()), lessThan(phases.indexOf("subplan-0")));
        assertThat(phases, hasSize(approximationPhases.size() + 2));
    }

    /**
     * The same subquery in two filters runs in one phase, and both filters get its result. That no other phase ran shows in the
     * drivers and in the plans, and the second filter logs that it took the result.
     */
    @TestLogging(value = SUB_PLANS_LOGGER + ":DEBUG", reason = "asserts that a sub-plan takes the result of another one")
    public void testSameSubqueryRunsInOnePhase() {
        createIndex();
        String subquery = "(FROM emps | WHERE id < 5 | KEEP id)";
        String query = format("""
            FROM emps
            | WHERE id IN %s
            | WHERE lang NOT IN %s
            | KEEP id
            | SORT id
            """, subquery, subquery);
        EsqlQueryResponse.Profile twice = profileTakingAResult(query, 1);
        // The second filter's own phase would have been subplan-1
        assertThat(phases(twice), contains("subplan-0", "main"));
        assertThat(planPhases(twice), contains("subplan-0", "main"));
        // lang is id % 3, so only the multiple of 3 has a lang that is not one of the ids below 5
        try (EsqlQueryResponse response = run(EsqlQueryRequest.syncEsqlQueryRequest(query))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(3))));
        }
    }

    /**
     * A named subquery that two filters read is a subquery in each of them once the query is analyzed, and runs in one phase like
     * {@link #testSameSubqueryRunsInOnePhase}.
     */
    @TestLogging(value = SUB_PLANS_LOGGER + ":DEBUG", reason = "asserts that a sub-plan takes the result of another one")
    public void testNamedSubqueryInTwoFiltersRunsInOnePhase() {
        createIndex();
        String query = """
            LET low_ids = (FROM emps | WHERE id < 5 | KEEP id);
            FROM emps
            | WHERE id IN (FROM low_ids)
            | WHERE lang NOT IN (FROM low_ids)
            | KEEP id
            | SORT id
            """;
        EsqlQueryResponse.Profile twice = profileTakingAResult(query, 1);
        assertThat(phases(twice), contains("subplan-0", "main"));
        assertThat(planPhases(twice), contains("subplan-0", "main"));
        try (EsqlQueryResponse response = run(EsqlQueryRequest.syncEsqlQueryRequest(query))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(3))));
        }
    }

    /**
     * A view that two filters read is a subquery in each of them too, and runs in one phase.
     */
    @TestLogging(value = SUB_PLANS_LOGGER + ":DEBUG", reason = "asserts that a sub-plan takes the result of another one")
    public void testViewInTwoFiltersRunsInOnePhase() {
        createIndex();
        String query = """
            FROM emps
            | WHERE id IN (FROM low_ids)
            | WHERE lang NOT IN (FROM low_ids)
            | KEEP id
            | SORT id
            """;
        try (Releasable view = createView("low_ids", "FROM emps | WHERE id < 5 | KEEP id")) {
            EsqlQueryResponse.Profile twice = profileTakingAResult(query, 1);
            assertThat(phases(twice), contains("subplan-0", "main"));
            assertThat(planPhases(twice), contains("subplan-0", "main"));
            try (EsqlQueryResponse response = run(EsqlQueryRequest.syncEsqlQueryRequest(query))) {
                assertThat(getValuesList(response), equalTo(List.of(List.of(3))));
            }
        }
    }

    /**
     * Subqueries that differ each run in a phase of their own, which also shows what {@link #testSameSubqueryRunsInOnePhase} would
     * see if the subquery ran twice.
     */
    public void testDifferentSubqueriesRunInTheirOwnPhases() {
        createIndex();
        EsqlQueryResponse.Profile profile = profile("""
            FROM emps
            | WHERE id IN (FROM emps | WHERE id < 5 | KEEP id)
            | WHERE lang NOT IN (FROM emps | WHERE id < 6 | KEEP id)
            | KEEP id
            """);
        assertThat(phases(profile), contains("subplan-0", "subplan-1", "main"));
        assertThat(planPhases(profile), contains("subplan-0", "subplan-1", "main"));
    }

    /**
     * The branches of a {@code FORK} that filter on the same subquery share its result.
     */
    @TestLogging(value = SUB_PLANS_LOGGER + ":DEBUG", reason = "asserts that a sub-plan takes the result of another one")
    public void testSameSubqueryInForkBranchesRunsInOnePhase() {
        createIndex();
        String subquery = "(FROM emps | WHERE id < 5 | KEEP id)";
        String query = format("""
            FROM emps
            | FORK (WHERE id IN %s)
                   (WHERE id NOT IN %s | EVAL lang = -1)
            | STATS c = COUNT(*) BY lang
            | SORT lang
            """, subquery, subquery);
        EsqlQueryResponse.Profile twice = profileTakingAResult(query, 1);
        assertThat(phases(twice), contains("subplan-0", "main"));
        assertThat(planPhases(twice), contains("subplan-0", "main"));
        try (EsqlQueryResponse response = run(EsqlQueryRequest.syncEsqlQueryRequest(query))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(6L, -1), List.of(1L, 0), List.of(2L, 1), List.of(1L, 2))));
        }
    }

    /**
     * A histogram with empty buckets is planned with a node whose properties are a set and maps of attributes. Its two uses are
     * compared, and the query returns what it did when each of them ran.
     */
    public void testSameSubqueryWithEmptyBuckets() {
        createIndex();
        String subquery = """
            (FROM emps | STATS c = COUNT(*) BY lang, b = BUCKET(id, 10, 0, 10, {"include_empty_buckets": true}) | KEEP c)""";
        String query = format("""
            FROM emps
            | EVAL a = id::long, z = lang::long
            | WHERE a IN %s
            | WHERE z IN %s
            | STATS n = COUNT(*)
            """, subquery, subquery);
        // Every count is 1, or 0 for an empty bucket. Only id 1 is one of them, and its lang, 1, is too.
        try (EsqlQueryResponse response = run(EsqlQueryRequest.syncEsqlQueryRequest(query))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(1L))));
        }
    }

    /**
     * The input of a {@code ROW} subquery is in its plan, and is released once the subquery has run. The second use takes the result
     * without that plan being read again. Both subqueries give 2, and the document with id 2 has lang 2.
     */
    @TestLogging(value = SUB_PLANS_LOGGER + ":DEBUG", reason = "asserts that a sub-plan takes the result of another one")
    public void testSameRowSubqueryRunsInOnePhase() {
        createIndex();
        String subquery = """
            (ROW x = ["a", "bb"] | MV_EXPAND x | STATS n = COUNT_DISTINCT(x) | EVAL n = n::integer | KEEP n)""";
        String query = format("""
            FROM emps
            | WHERE id IN %s
            | WHERE lang IN %s
            | KEEP id
            """, subquery, subquery);
        assertThat(phases(profileTakingAResult(query, 1)), contains("subplan-0", "main"));
        try (EsqlQueryResponse response = run(EsqlQueryRequest.syncEsqlQueryRequest(query))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(2))));
        }
    }

    /**
     * Two {@code FUSE} that differ only in their options are two queries. The {@code rank_constant} of the first keeps every score
     * above the filter, that of the second none, so the {@code IN} keeps every row and the {@code NOT IN} removes none.
     */
    public void testFuseWithOtherOptionsRunsTwice() {
        createIndex();
        String fuse = "(FROM emps | EVAL s = id::double, k = id::keyword, g = lang::keyword | SORT id | LIMIT 10"
            + " | FUSE RRF SCORE BY s KEY BY k GROUP BY g WITH {\"rank_constant\": %s} | WHERE s > 0.1 | KEEP id)";
        String query = "FROM emps | WHERE id IN " + format(fuse, 1) + " | WHERE id NOT IN " + format(fuse, 100) + " | STATS n = COUNT(*)";
        assertThat(phases(profile(query)), contains("subplan-0", "subplan-1", "main"));
        try (EsqlQueryResponse response = run(EsqlQueryRequest.syncEsqlQueryRequest(query))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(10L))));
        }
    }

    /**
     * A full-text function holds a query builder, which is compared like any other property.
     */
    @TestLogging(value = SUB_PLANS_LOGGER + ":DEBUG", reason = "asserts that a sub-plan takes the result of another one")
    public void testSameSubqueryWithMatchRunsInOnePhase() {
        assertAcked(client().admin().indices().prepareCreate("docs").setMapping("id", "type=integer", "title", "type=text"));
        for (int i = 1; i <= 6; i++) {
            prepareIndex("docs").setSource(Map.of("id", i, "title", "Document " + i)).get();
        }
        client().admin().indices().prepareRefresh("docs").get();
        String query = """
            FROM docs
            | EVAL k = id + 1
            | WHERE id IN (FROM docs | WHERE MATCH(title, "Document") | KEEP id)
            | WHERE k NOT IN (FROM docs | WHERE MATCH(title, "Document") | KEEP id)
            | KEEP id
            """;
        assertThat(phases(profileTakingAResult(query, 1)), contains("subplan-0", "main"));
        // Every document matches, and only the last one is not followed by another
        try (EsqlQueryResponse response = run(EsqlQueryRequest.syncEsqlQueryRequest(query))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(6))));
        }
    }

    /**
     * Profiles a query in which the sub-plan with the given id takes the result of another one instead of running.
     */
    private EsqlQueryResponse.Profile profileTakingAResult(String query, int id) {
        try (var mockLog = MockLog.capture(SubPlans.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "sub-plan [" + id + "] takes a result",
                    SUB_PLANS_LOGGER,
                    Level.DEBUG,
                    "Sub-plan [" + id + "] takes the result of a sub-plan that ran before*"
                )
            );
            EsqlQueryResponse.Profile profile = profile(query);
            mockLog.assertAllExpectationsMatched();
            return profile;
        }
    }

    /**
     * The phases of the plans, in the order the phases ran.
     */
    private static List<String> planPhases(EsqlQueryResponse.Profile profile) {
        List<String> phases = new ArrayList<>();
        for (PlanProfile plan : profile.plans()) {
            if (phases.contains(plan.phase()) == false) {
                phases.add(plan.phase());
            }
        }
        return phases;
    }

    /**
     * The phases of the drivers, in the order the phases ran.
     */
    private static List<String> phases(EsqlQueryResponse.Profile profile) {
        List<String> phases = new ArrayList<>();
        for (DriverProfile driver : profile.drivers()) {
            if (phases.contains(driver.phase()) == false) {
                phases.add(driver.phase());
            }
        }
        return phases;
    }

    private void createIndex() {
        assertAcked(client().admin().indices().prepareCreate("emps").setMapping("id", "type=integer", "lang", "type=integer"));
        for (int i = 1; i <= 10; i++) {
            prepareIndex("emps").setSource(Map.of("id", i, "lang", i % 3)).get();
        }
        client().admin().indices().prepareRefresh("emps").get();
    }

    private Releasable createView(String name, String query) {
        assertAcked(
            client().execute(
                PutViewAction.INSTANCE,
                new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new View(name, query, null, false))
            )
        );
        return () -> assertAcked(
            client().execute(
                DeleteViewAction.INSTANCE,
                new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new String[] { name }, false)
            )
        );
    }

    private EsqlQueryResponse.Profile profile(String query) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query);
        request.profile(true);
        try (EsqlQueryResponse response = run(request)) {
            return response.profile();
        }
    }
}
