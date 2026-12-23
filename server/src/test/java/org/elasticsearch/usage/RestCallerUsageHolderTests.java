/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.usage;

import org.elasticsearch.test.ESTestCase;

import java.util.Map;

import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;

public class RestCallerUsageHolderTests extends ESTestCase {

    public void testNothingRecordedGivesEmptySnapshot() {
        assertThat(new RestCallerUsageHolder().snapshot(), anEmptyMap());
    }

    public void testCountsTotalAndFailedPerHandlerOriginAndClient() {
        RestCallerUsageHolder holder = new RestCallerUsageHolder();
        holder.record("esql_query", RestOrigin.NO_ORIGIN, DirectClient.GRAFANA, false);
        holder.record("esql_query", RestOrigin.NO_ORIGIN, DirectClient.GRAFANA, true);
        holder.record("esql_query", RestOrigin.NO_ORIGIN, DirectClient.PYTHON, false);
        holder.record("search_action", RestOrigin.NO_ORIGIN, DirectClient.GRAFANA, false);

        assertThat(
            holder.snapshot(),
            equalTo(
                Map.of(
                    "esql_query",
                    Map.of(
                        "rest_origins",
                        Map.of("no_origin", Map.of("total", 3L, "failed", 1L)),
                        "direct_clients",
                        Map.of("grafana", Map.of("total", 2L, "failed", 1L), "python", Map.of("total", 1L, "failed", 0L))
                    ),
                    "search_action",
                    Map.of(
                        "rest_origins",
                        Map.of("no_origin", Map.of("total", 1L, "failed", 0L)),
                        "direct_clients",
                        Map.of("grafana", Map.of("total", 1L, "failed", 0L))
                    )
                )
            )
        );
    }

    public void testRequestsFromKibanaAreNotCountedByClient() {
        RestCallerUsageHolder holder = new RestCallerUsageHolder();
        holder.record("esql_query", RestOrigin.KIBANA, DirectClient.OTHER, true);

        assertThat(
            holder.snapshot(),
            equalTo(
                Map.of(
                    "esql_query",
                    Map.of("rest_origins", Map.of("kibana", Map.of("total", 1L, "failed", 1L)), "direct_clients", Map.of())
                )
            )
        );
    }

    public void testUnseenLabelsAreLeftOut() {
        RestCallerUsageHolder holder = new RestCallerUsageHolder();
        holder.record("sql_query", RestOrigin.FLEET, DirectClient.CURL, false);

        @SuppressWarnings("unchecked")
        Map<String, Object> origins = (Map<String, Object>) ((Map<String, Object>) holder.snapshot().get("sql_query")).get("rest_origins");
        assertThat(origins, hasKey("fleet"));
        assertThat(origins, not(hasKey("kibana")));
    }
}
