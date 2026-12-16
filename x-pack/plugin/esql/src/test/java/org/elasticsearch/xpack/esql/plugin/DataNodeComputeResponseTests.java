/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;

import java.io.IOException;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class DataNodeComputeResponseTests extends ESTestCase {

    public void testLoadRoundTrip() throws IOException {
        int queueSize = between(0, 1000);
        long serviceTimeEWMA = randomLongBetween(1, 10_000_000_000L);
        DataNodeComputeResponse response = roundTrip(
            new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()).withNodeLoad(queueSize, serviceTimeEWMA),
            TransportVersion.current()
        );
        assertThat(response.nodeQueueSize(), equalTo(queueSize));
        assertThat(response.serviceTimeEWMA(), equalTo(serviceTimeEWMA));
    }

    /**
     * A node of an older version reads and writes no load, and the coordinator then records none.
     */
    public void testNoLoadBeforeItsTransportVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_data_node_load"));
        DataNodeComputeResponse response = roundTrip(
            new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()).withNodeLoad(between(0, 1000), randomLongBetween(1, 1000)),
            before
        );
        assertThat(response.nodeQueueSize(), equalTo(DataNodeComputeResponse.UNKNOWN_LOAD));
        assertThat(response.serviceTimeEWMA(), equalTo((long) DataNodeComputeResponse.UNKNOWN_LOAD));
    }

    private static DataNodeComputeResponse roundTrip(DataNodeComputeResponse response, TransportVersion version) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(version);
            response.writeTo(out);
            StreamInput in = out.bytes().streamInput();
            in.setTransportVersion(version);
            return new DataNodeComputeResponse(in, new ThreadContext(Settings.EMPTY));
        }
    }
}
