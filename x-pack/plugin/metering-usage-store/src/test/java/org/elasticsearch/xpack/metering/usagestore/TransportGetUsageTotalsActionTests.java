/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockUtils;

import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TransportGetUsageTotalsActionTests extends ESTestCase {

    private static final LocalDate SINCE = LocalDate.of(2027, 1, 1);
    private static final LocalDate UNTIL = LocalDate.of(2028, 1, 1);

    /** Nothing is read yet: the answer names the cluster's own UUID and holds no instance groups. */
    public void testAnswersTheOwnClusterUuidAndNoInstanceGroups() throws Exception {
        String clusterUuid = randomUUID();
        GetUsageTotalsAction.Response response = execute(clusterUuid, new GetUsageTotalsAction.Request(null, null));
        assertThat(response.clusterUuid(), equalTo(clusterUuid));
        assertThat(response.since(), nullValue());
        assertThat(response.until(), nullValue());
        assertThat(response.instanceGroups(), anEmptyMap());
        assertThat(Strings.toString(response), equalTo(Strings.format("""
            {"cluster_uuid":"%s","since":null,"until":null,"instance_groups":{}}""", clusterUuid)));
    }

    public void testEchoesTheRange() throws Exception {
        GetUsageTotalsAction.Response response = execute("own-uuid", new GetUsageTotalsAction.Request(SINCE, UNTIL));
        assertThat(response.since(), equalTo(SINCE));
        assertThat(response.until(), equalTo(UNTIL));
        assertThat(Strings.toString(response), equalTo("""
            {"cluster_uuid":"own-uuid","since":"2027-01-01","until":"2028-01-01","instance_groups":{}}"""));
    }

    public void testEchoesEitherEndOfTheRange() throws Exception {
        GetUsageTotalsAction.Response sinceOnly = execute("own-uuid", new GetUsageTotalsAction.Request(SINCE, null));
        assertThat(Strings.toString(sinceOnly), equalTo("""
            {"cluster_uuid":"own-uuid","since":"2027-01-01","until":null,"instance_groups":{}}"""));
        GetUsageTotalsAction.Response untilOnly = execute("own-uuid", new GetUsageTotalsAction.Request(null, UNTIL));
        assertThat(Strings.toString(untilOnly), equalTo("""
            {"cluster_uuid":"own-uuid","since":null,"until":"2028-01-01","instance_groups":{}}"""));
    }

    /** The shape the store's totals take once they are read: per instance group id, then per usage type, both sorted. */
    public void testTheResponseShapeWithTotals() {
        GetUsageTotalsAction.Response response = new GetUsageTotalsAction.Response(
            "own-uuid",
            SINCE,
            UNTIL,
            Map.of(
                "restored-uuid",
                Map.of("workflows", new UsageTotal(7, Instant.parse("2027-02-01T00:00:00Z"))),
                "own-uuid",
                Map.of(
                    "workflows",
                    new UsageTotal(12345, Instant.parse("2027-01-04T10:15:00Z")),
                    "agent_builder",
                    new UsageTotal(0, Instant.parse("2027-03-05T06:07:08.009Z"))
                )
            )
        );
        assertThat(response.instanceGroups().keySet(), contains("own-uuid", "restored-uuid"));
        assertThat(response.instanceGroups().get("own-uuid").keySet(), contains("agent_builder", "workflows"));
        assertThat(Strings.toString(response), equalTo("""
            {"cluster_uuid":"own-uuid","since":"2027-01-01","until":"2028-01-01","instance_groups":{\
            "own-uuid":{"agent_builder":{"total":0,"first_usage":"2027-03-05T06:07:08.009Z"},\
            "workflows":{"total":12345,"first_usage":"2027-01-04T10:15:00Z"}},\
            "restored-uuid":{"workflows":{"total":7,"first_usage":"2027-02-01T00:00:00Z"}}}}"""));
    }

    /** The action validates the request before it runs, as any transport action does. */
    public void testAnEmptyRangeIsRejected() {
        PlainActionFuture<GetUsageTotalsAction.Response> future = new PlainActionFuture<>();
        action(randomUUID()).execute(null, new GetUsageTotalsAction.Request(SINCE, SINCE), future);
        Exception e = expectThrows(ActionRequestValidationException.class, future::actionGet);
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString("[until] must be after [since]"));
    }

    private static GetUsageTotalsAction.Response execute(String clusterUuid, GetUsageTotalsAction.Request request) throws Exception {
        PlainActionFuture<GetUsageTotalsAction.Response> future = new PlainActionFuture<>();
        action(clusterUuid).doExecute(null, request, future);
        return future.get();
    }

    private static TransportGetUsageTotalsAction action(String clusterUuid) {
        // mocked, as the action takes nothing but the cluster UUID from the cluster service
        ClusterService clusterService = mock(ClusterService.class);
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT).metadata(Metadata.builder().clusterUUID(clusterUuid)).build();
        when(clusterService.state()).thenReturn(state);
        return new TransportGetUsageTotalsAction(
            MockUtils.setupTransportServiceWithThreadpoolExecutor(),
            new ActionFilters(Set.of()),
            clusterService
        );
    }
}
