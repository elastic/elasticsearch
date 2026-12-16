/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.telemetry;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MapMatcher;
import org.elasticsearch.xpack.core.watcher.common.stats.Counters;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.hamcrest.Matchers.equalTo;

public class MetricsTests extends ESTestCase {

    public void testRestOriginsStartAtZero() {
        MapMatcher expected = matchesMap();
        for (RestOrigin origin : RestOrigin.values()) {
            expected = expected.entry(origin.toString(), operations(0, 0));
        }
        assertMap(restOrigins(newMetrics().stats()), expected);
    }

    public void testRestOriginsSumToRestQueries() {
        Metrics metrics = newMetrics();
        Map<RestOrigin, Long> totals = new EnumMap<>(RestOrigin.class);
        Map<RestOrigin, Long> failures = new EnumMap<>(RestOrigin.class);
        int queries = between(1, 50);
        long failed = 0;
        for (int i = 0; i < queries; i++) {
            RestOrigin origin = randomFrom(RestOrigin.values());
            metrics.total(origin);
            totals.merge(origin, 1L, Long::sum);
            if (randomBoolean()) {
                metrics.failed(origin);
                failures.merge(origin, 1L, Long::sum);
                failed++;
            }
        }

        Counters stats = metrics.stats();
        MapMatcher expected = matchesMap();
        for (RestOrigin origin : RestOrigin.values()) {
            expected = expected.entry(origin.toString(), operations(totals.getOrDefault(origin, 0L), failures.getOrDefault(origin, 0L)));
        }
        assertMap(restOrigins(stats), expected);
        assertThat(stats.get("queries.rest.total"), equalTo((long) queries));
        assertThat(stats.get("queries.rest.failed"), equalTo(failed));
        assertThat(stats.get("queries.kibana.total"), equalTo(0L));
        assertThat(stats.get("queries.kibana.failed"), equalTo(0L));
        assertThat(stats.get("queries._all.total"), equalTo((long) queries));
        assertThat(stats.get("queries._all.failed"), equalTo(failed));
    }

    public void testSourceCommandsStartAtZeroWithLowercaseKeys() {
        MapMatcher expected = matchesMap();
        for (QuerySourceCommand sourceCommand : QuerySourceCommand.values()) {
            expected = expected.entry(sourceCommand.name().toLowerCase(Locale.ROOT), operations(0, 0));
        }
        assertMap(sourceCommands(newMetrics().stats()), expected);
    }

    public void testSourceCommandsCountSucceededAndFailedQueries() {
        Metrics metrics = newMetrics();
        Map<QuerySourceCommand, Long> totals = new EnumMap<>(QuerySourceCommand.class);
        Map<QuerySourceCommand, Long> failures = new EnumMap<>(QuerySourceCommand.class);
        int queries = between(1, 50);
        for (int i = 0; i < queries; i++) {
            QuerySourceCommand sourceCommand = randomFrom(QuerySourceCommand.values());
            totals.merge(sourceCommand, 1L, Long::sum);
            if (randomBoolean()) {
                metrics.incSourceCommandFailed(sourceCommand);
                failures.merge(sourceCommand, 1L, Long::sum);
            } else {
                metrics.incSourceCommandSucceeded(sourceCommand);
            }
        }

        MapMatcher expected = matchesMap();
        for (QuerySourceCommand sourceCommand : QuerySourceCommand.values()) {
            expected = expected.entry(
                sourceCommand.name().toLowerCase(Locale.ROOT),
                operations(totals.getOrDefault(sourceCommand, 0L), failures.getOrDefault(sourceCommand, 0L))
            );
        }
        assertMap(sourceCommands(metrics.stats()), expected);
    }

    public void testIndexModesStartAtZeroWithModeNamesAsKeys() {
        MapMatcher expected = matchesMap();
        for (IndexMode indexMode : IndexMode.availableModes()) {
            expected = expected.entry(indexMode.getName(), 0L);
        }
        assertMap(indexModes(newMetrics().stats()), expected);
    }

    public void testIndexModesCountEachModeOncePerQuery() {
        Metrics metrics = newMetrics();
        metrics.incIndexModes(EnumSet.of(IndexMode.STANDARD, IndexMode.TIME_SERIES));
        metrics.incIndexModes(EnumSet.of(IndexMode.STANDARD));
        metrics.incIndexModes(EnumSet.noneOf(IndexMode.class));

        MapMatcher expected = matchesMap();
        for (IndexMode indexMode : IndexMode.availableModes()) {
            long count = switch (indexMode) {
                case STANDARD -> 2L;
                case TIME_SERIES -> 1L;
                case LOGSDB, LOOKUP, COLUMNAR, LOGSDB_COLUMNAR, VECTORDB_DOCUMENT, VECTORDB_COLUMNAR -> 0L;
            };
            expected = expected.entry(indexMode.getName(), count);
        }
        assertMap(indexModes(metrics.stats()), expected);
    }

    public void testQueriesKeysAreUnchanged() {
        Metrics metrics = newMetrics();
        metrics.total(randomFrom(RestOrigin.values()));
        @SuppressWarnings("unchecked")
        Map<String, Object> queries = (Map<String, Object>) metrics.stats().toNestedMap().get("queries");
        assertThat(queries.keySet(), equalTo(Set.of("rest", "kibana", "_all")));
    }

    private static Metrics newMetrics() {
        return new Metrics(TEST_FUNCTION_REGISTRY, randomBoolean(), randomBoolean());
    }

    private static MapMatcher operations(long total, long failed) {
        return matchesMap().entry("total", total).entry("failed", failed);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> restOrigins(Counters stats) {
        return (Map<String, Object>) stats.toNestedMap().get("rest_origins");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> indexModes(Counters stats) {
        return (Map<String, Object>) stats.toNestedMap().get("index_modes");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> sourceCommands(Counters stats) {
        return (Map<String, Object>) stats.toNestedMap().get("source_commands");
    }
}
