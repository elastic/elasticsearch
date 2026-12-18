/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.ml.autoscaling;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.core.ml.autoscaling.MlAutoscalingStats.NodeDeletionCost;

import java.io.IOException;
import java.util.List;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;

public class MlAutoscalingStatsTests extends AbstractWireSerializingTestCase<MlAutoscalingStats> {

    public static MlAutoscalingStats randomAutoscalingResources() {
        return new MlAutoscalingStats(
            randomIntBetween(0, 100), // nodes
            randomNonNegativeLong(), // currentPerNodeMemoryBytes
            randomNonNegativeLong(), // modelMemoryInBytes
            randomIntBetween(0, 100), // currentTotalProcessorsInUse
            randomIntBetween(0, 100), // wantedMinNodes
            randomNonNegativeLong(), // extraPerNodeMemoryBytes
            randomIntBetween(0, 100), // wantedExtraPerNodeNodeProcessors
            randomNonNegativeLong(), // wantedExtraModelMemoryBytes
            randomIntBetween(0, 100), // wantedExtraProcessors
            randomNonNegativeLong(), // unwantedNodeMemoryBytesToRemove
            randomNonNegativeLong(), // currentPerNodeMemoryOverheadBytes
            randomDeletionCosts()
        );
    }

    private static List<NodeDeletionCost> randomDeletionCosts() {
        return IntStream.range(0, randomIntBetween(0, 5))
            .mapToObj(i -> new NodeDeletionCost(randomIdentifier(), randomAlphaOfLength(8), randomIntBetween(0, 2000)))
            .toList();
    }

    public void testDeletionCostsAreNotSentToOlderNodes() throws IOException {
        MlAutoscalingStats stats = randomAutoscalingResources().withNodeDeletionCosts(
            List.of(new NodeDeletionCost("id", "name", randomIntBetween(0, 2000)))
        );
        TransportVersion older = TransportVersionUtils.getPreviousVersion(MlAutoscalingStats.ML_AUTOSCALING_NODE_DELETION_COSTS);
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(older);
            stats.writeTo(out);
            StreamInput in = out.bytes().streamInput();
            in.setTransportVersion(older);
            assertThat(new MlAutoscalingStats(in), equalTo(stats.withNodeDeletionCosts(List.of())));
            assertThat("an older node reads every byte that was written", in.available(), equalTo(0));
        }
        assertThat(copyInstance(stats, MlAutoscalingStats.ML_AUTOSCALING_NODE_DELETION_COSTS), equalTo(stats));
    }

    @Override
    protected Writeable.Reader<MlAutoscalingStats> instanceReader() {
        return MlAutoscalingStats::new;
    }

    @Override
    protected MlAutoscalingStats createTestInstance() {
        return randomAutoscalingResources();
    }

    @Override
    protected MlAutoscalingStats mutateInstance(MlAutoscalingStats instance) throws IOException {
        return null; // TODO
    }
}
