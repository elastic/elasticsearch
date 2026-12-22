/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.cluster.node.usage;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertToXContentEquivalent;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class NodeUsageTests extends ESTestCase {

    private static final Map<String, Object> CALLERS = Map.of(
        "esql_query",
        Map.of(
            "rest_origins",
            Map.of("kibana", Map.of("total", 120L, "failed", 3L)),
            "direct_clients",
            Map.of("grafana", Map.of("total", 180L, "failed", 2L))
        )
    );

    private static NodeUsage nodeUsage(Map<String, Object> callers) {
        return new NodeUsage(DiscoveryNodeUtils.create("node"), 2L, 1L, Map.of("esql_query", 300L), callers, Map.of());
    }

    public void testRestActionCallersAreRenderedNextToRestActions() throws IOException {
        XContentBuilder builder = JsonXContent.contentBuilder().startObject();
        nodeUsage(CALLERS).toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();

        assertToXContentEquivalent(
            new BytesArray(
                "{\"since\":1,\"rest_actions\":{\"esql_query\":300},\"rest_action_callers\":{\"esql_query\":{"
                    + "\"rest_origins\":{\"kibana\":{\"total\":120,\"failed\":3}},"
                    + "\"direct_clients\":{\"grafana\":{\"total\":180,\"failed\":2}}}},\"aggregations\":{}}"
            ),
            BytesReference.bytes(builder),
            XContentType.JSON
        );
    }

    public void testWireRoundTrip() throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        nodeUsage(CALLERS).writeTo(out);
        try (StreamInput in = out.bytes().streamInput()) {
            assertThat(new NodeUsage(in).getRestCallerUsage(), equalTo(CALLERS));
        }
    }

    public void testCallersAreAbsentWhenNotRequested() throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        nodeUsage(null).writeTo(out);
        try (StreamInput in = out.bytes().streamInput()) {
            assertThat(new NodeUsage(in).getRestCallerUsage(), nullValue());
        }
    }

    public void testCallersAreNotSentToOlderNodes() throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(TransportVersion.minimumCompatible());
        nodeUsage(CALLERS).writeTo(out);
        try (StreamInput in = out.bytes().streamInput()) {
            in.setTransportVersion(TransportVersion.minimumCompatible());
            assertThat(new NodeUsage(in).getRestCallerUsage(), nullValue());
        }
    }
}
