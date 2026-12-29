/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.Strings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;

public class QueryCostTests extends ESTestCase {

    public void testTotalIsTheSharedSum() {
        long planning = randomLongBetween(0, 1L << 40);
        long splitDiscovery = randomLongBetween(0, 1L << 40);
        long execution = randomLongBetween(0, 1L << 40);
        long read = randomLongBetween(0, 1L << 40);
        QueryCost cost = new QueryCost(planning, splitDiscovery, execution, read);
        assertThat(cost.totalNanos(), equalTo(QueryMetricsListener.billedCpuNanos(planning, splitDiscovery, execution, read)));
        assertThat(cost.totalNanos(), equalTo(planning + splitDiscovery + execution + read));
    }

    /** The driver {@code cpu_nanos} alone is not the cost: the read CPU of the I/O threads is part of it. */
    public void testReadCpuIsPartOfTheCost() {
        QueryCost cost = new QueryCost(0, 160_000_000L, 1_700_000_000L, 57_900_000_000L);
        assertThat(cost.fqs(), closeTo(59.76, 1e-9));
    }

    /** A negative component is an anomaly: it counts as 0 and never reduces what another component counted. */
    public void testNegativeComponentCountsAsZero() {
        assertThat(new QueryCost(-5, 7, 11, 13).totalNanos(), equalTo(31L));
        assertThat(new QueryCost(5, -7, 11, -13).totalNanos(), equalTo(16L));
        assertThat(new QueryCost(-1, -1, -1, -1).totalNanos(), equalTo(0L));
        assertThat(new QueryCost(-1, -1, -1, -1).fqs(), equalTo(0.0));
    }

    public void testFqsIsNotRounded() {
        assertThat(new QueryCost(0, 0, 1, 0).fqs(), equalTo(1e-9));
        assertThat(new QueryCost(0, 0, 0, 0).fqs(), equalTo(0.0));
    }

    public void testFromProfileAndDriverCpu() {
        EsqlQueryProfile profile = new EsqlQueryProfile();
        profile.planningCpuNanos(5);
        profile.addSplitDiscoveryCpuNanos(7);
        assertThat(QueryCost.of(profile, 11, 13), equalTo(new QueryCost(5, 7, 11, 13)));
    }

    public void testXContent() throws IOException {
        QueryCost cost = new QueryCost(1_000_000_000L, 500_000_000L, 2_000_000_000L, 3_000_000_000L);
        XContentBuilder builder = XContentFactory.jsonBuilder();
        QueryCost.PROFILE_SCHEMA.write(builder, cost, ToXContent.EMPTY_PARAMS);
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), Strings.toString(builder))) {
            Map<String, Object> map = parser.map();
            assertThat(
                map,
                equalTo(
                    Map.of(
                        QueryCost.UNIT_NAME,
                        6.5,
                        "cpu_nanos",
                        2_000_000_000,
                        "read_cpu_nanos",
                        3_000_000_000L,
                        "planning_cpu_nanos",
                        1_000_000_000,
                        "split_discovery_cpu_nanos",
                        500_000_000
                    )
                )
            );
        }
    }

    public void testProfileShowsCostOnlyForExternalSources() throws IOException {
        EsqlExecutionInfo external = EsqlExecutionInfoTests.createEsqlExecutionInfo(false);
        external.markExternalSource();
        external.queryProfile().planningCpuNanos(1_000_000_000L);
        Map<String, Object> cost = costOf(profileOf(external));
        assertNotNull(cost);
        assertThat(cost.get(QueryCost.UNIT_NAME), equalTo(6.0));
        assertThat(cost.get("cpu_nanos"), equalTo(2_000_000_000));
        assertThat(cost.get("read_cpu_nanos"), equalTo(3_000_000_000L));

        assertFalse(profileOf(EsqlExecutionInfoTests.createEsqlExecutionInfo(false)).containsKey(EsqlQueryResponse.COST_FIELD));
        assertFalse(profileOf(null).containsKey(EsqlQueryResponse.COST_FIELD));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> costOf(Map<String, Object> profile) {
        return (Map<String, Object>) profile.get(EsqlQueryResponse.COST_FIELD);
    }

    /** The profile of a query with 2 seconds of driver CPU and 3 of read CPU, as the response renders it. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> profileOf(EsqlExecutionInfo executionInfo) throws IOException {
        var profile = new EsqlQueryResponse.Profile(List.of(), List.of(), null);
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject();
            var chunks = EsqlQueryResponse.profileXContent(
                profile,
                executionInfo,
                QueryCost.ifExternalSource(executionInfo, 2_000_000_000L, 3_000_000_000L)
            ).toXContentChunked(ToXContent.EMPTY_PARAMS);
            while (chunks.hasNext()) {
                chunks.next().toXContent(builder, ToXContent.EMPTY_PARAMS);
            }
            builder.endObject();
            try (XContentParser parser = createParser(XContentType.JSON.xContent(), Strings.toString(builder))) {
                return (Map<String, Object>) parser.map().get("profile");
            }
        }
    }
}
