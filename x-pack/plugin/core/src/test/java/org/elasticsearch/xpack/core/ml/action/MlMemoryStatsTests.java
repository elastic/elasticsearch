/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.ml.action;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.transport.TransportAddress;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.xpack.core.ml.action.MlMemoryAction.Response.MlMemoryStats;

import java.net.InetAddress;

public class MlMemoryStatsTests extends AbstractWireSerializingTestCase<MlMemoryStats> {

    @Override
    protected Writeable.Reader<MlMemoryStats> instanceReader() {
        return MlMemoryStats::new;
    }

    @Override
    protected MlMemoryStats createTestInstance() {
        return createTestInstance(randomNode());
    }

    @Override
    protected MlMemoryStats mutateInstance(MlMemoryStats instance) {
        DiscoveryNode node = instance.getNode();
        ByteSizeValue memTotal = instance.getMemTotal();
        ByteSizeValue memAdjustedTotal = instance.getMemAdjustedTotal();
        ByteSizeValue mlMax = instance.getMlMax();
        ByteSizeValue mlNativeCodeOverhead = instance.getMlNativeCodeOverhead();
        ByteSizeValue mlAnomalyDetectors = instance.getMlAnomalyDetectors();
        ByteSizeValue mlDataFrameAnalytics = instance.getMlDataFrameAnalytics();
        ByteSizeValue mlNativeInference = instance.getMlNativeInference();
        ByteSizeValue jvmHeapMax = instance.getJvmHeapMax();
        ByteSizeValue jvmInferenceMax = instance.getJvmInferenceMax();
        ByteSizeValue jvmInference = instance.getJvmInference();
        // Change exactly one field, so that a field ignored by equals/hashCode is caught
        switch (between(0, 10)) {
            case 0 -> node = randomValueOtherThan(node, MlMemoryStatsTests::randomNode);
            case 1 -> memTotal = randomValueOtherThan(memTotal, () -> ByteSizeValue.ofGb(randomLongBetween(1, 64)));
            case 2 -> memAdjustedTotal = randomValueOtherThan(memAdjustedTotal, () -> ByteSizeValue.ofGb(randomLongBetween(1, 64)));
            case 3 -> mlMax = randomValueOtherThan(mlMax, () -> ByteSizeValue.ofGb(randomLongBetween(0, 48)));
            case 4 -> mlNativeCodeOverhead = randomValueOtherThan(
                mlNativeCodeOverhead,
                () -> ByteSizeValue.ofMb(randomLongBetween(0, 20000))
            );
            case 5 -> mlAnomalyDetectors = randomValueOtherThan(mlAnomalyDetectors, () -> ByteSizeValue.ofMb(randomLongBetween(0, 20000)));
            case 6 -> mlDataFrameAnalytics = randomValueOtherThan(
                mlDataFrameAnalytics,
                () -> ByteSizeValue.ofMb(randomLongBetween(0, 20000))
            );
            case 7 -> mlNativeInference = randomValueOtherThan(mlNativeInference, () -> ByteSizeValue.ofKb(randomLongBetween(0, 30000)));
            case 8 -> jvmHeapMax = randomValueOtherThan(jvmHeapMax, () -> ByteSizeValue.ofGb(randomLongBetween(0, 32)));
            case 9 -> jvmInferenceMax = randomValueOtherThan(jvmInferenceMax, () -> ByteSizeValue.ofGb(randomLongBetween(0, 16)));
            case 10 -> jvmInference = randomValueOtherThan(jvmInference, () -> ByteSizeValue.ofMb(randomLongBetween(0, 10000)));
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new MlMemoryStats(
            node,
            memTotal,
            memAdjustedTotal,
            mlMax,
            mlNativeCodeOverhead,
            mlAnomalyDetectors,
            mlDataFrameAnalytics,
            mlNativeInference,
            jvmHeapMax,
            jvmInferenceMax,
            jvmInference
        );
    }

    private static DiscoveryNode randomNode() {
        return DiscoveryNodeUtils.create(
            randomAlphaOfLength(20),
            new TransportAddress(InetAddress.getLoopbackAddress(), randomIntBetween(1024, 65535))
        );
    }

    static MlMemoryStats createTestInstance(DiscoveryNode node) {
        return new MlMemoryStats(
            node,
            ByteSizeValue.ofGb(randomLongBetween(1, 64)),
            ByteSizeValue.ofGb(randomLongBetween(1, 64)),
            ByteSizeValue.ofGb(randomLongBetween(0, 48)),
            ByteSizeValue.ofMb(randomLongBetween(0, 20000)),
            ByteSizeValue.ofMb(randomLongBetween(0, 20000)),
            ByteSizeValue.ofMb(randomLongBetween(0, 20000)),
            ByteSizeValue.ofKb(randomLongBetween(0, 30000)),
            ByteSizeValue.ofGb(randomLongBetween(0, 32)),
            ByteSizeValue.ofGb(randomLongBetween(0, 16)),
            ByteSizeValue.ofMb(randomLongBetween(0, 10000))
        );
    }
}
