/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Checks that the query a runtime {@code match} compiles is charged to the request circuit breaker.
 */
public class RuntimeMatchBreakerIT extends AbstractEsqlIntegTestCase {

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            // The test framework picks the request breaker's type and overhead at random. A noop breaker never breaks.
            .put(
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_OVERHEAD_SETTING.getKey(),
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_OVERHEAD_SETTING.getDefault(Settings.EMPTY)
            )
            .put(
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(),
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getDefault(Settings.EMPTY)
            )
            .build();
    }

    /**
     * The Levenshtein automata of 20 long terms take several megabytes. A request breaker with less room fails the
     * query, while the same query without fuzziness runs.
     */
    public void testFuzzyMatchIsChargedToRequestBreaker() {
        List<String> terms = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            terms.add(randomAlphaOfLength(30).toLowerCase(Locale.ROOT));
        }
        String rows = "ROW content = to_text([\"the quick brown fox\", \"the lazy dog\"]) | MV_EXPAND content";
        String text = String.join(" ", terms);
        String plain = rows + " | WHERE match(content, \"" + text + " fox\")";
        String fuzzy = rows + " | WHERE match(content, \"" + text + " fxo\", {\"fuzziness\": \"AUTO\"})";

        try (var response = run(fuzzy)) {
            assertThat(getValuesList(response), hasSize(1));
        }

        setRequestCircuitBreakerLimit(ByteSizeValue.ofMb(1));
        try {
            try (var response = run(plain)) {
                assertThat(getValuesList(response), hasSize(1));
            }
            Exception e = expectThrows(Exception.class, () -> run(fuzzy).close());
            CircuitBreakingException breaking = (CircuitBreakingException) ExceptionsHelper.unwrap(e, CircuitBreakingException.class);
            assertThat(e.toString(), breaking, notNullValue());
            assertThat(breaking.getMessage(), containsString("esql_runtime_search"));
            ensureBlocksReleased();
        } finally {
            setRequestCircuitBreakerLimit(null);
        }
    }
}
