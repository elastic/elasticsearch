/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.telemetry;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MapMatcher;
import org.elasticsearch.xpack.core.watcher.common.stats.Counters;

import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;

public class MetricsTests extends ESTestCase {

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

    private static Metrics newMetrics() {
        return new Metrics(TEST_FUNCTION_REGISTRY, randomBoolean(), randomBoolean());
    }

    private static MapMatcher operations(long total, long failed) {
        return matchesMap().entry("total", total).entry("failed", failed);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> sourceCommands(Counters stats) {
        return (Map<String, Object>) stats.toNestedMap().get("source_commands");
    }
}
