/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.test.cluster.stateless.local;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.indices.recovery.DataNodeRecoveryThrottlingSettings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.cluster.stateless.local.DefaultStatelessSettingsProvider.RecoveryThrottlingMode;

import java.util.Map;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class DefaultStatelessSettingsProviderTests extends ESTestCase {

    /// The heap-based primary recovery limit of the test node should match that of a production node with 1GB to 31GB of heap.
    public void testMasterRecoveryThrottlingHeapSimulation() {
        final Map<String, String> settings = DefaultStatelessSettingsProvider.dataNodeRecoveryThrottlingSettings(
            RecoveryThrottlingMode.MASTER,
            random()
        );

        // StatelessThrottlingConcurrentRecoveriesAllocationDecider allows round(heap in GB * rate) concurrent primary
        // recoveries on the test node (and ThrottlingAllocationDecider separately caps them at node_concurrent_recoveries)
        final double recoveriesPerHeapGb = Double.parseDouble(
            settings.get("cluster.routing.allocation.concurrent_primary_recoveries_per_heap_gb")
        );
        final double testNodeHeapGb = ByteSizeValue.ofBytes(DefaultStatelessSettingsProvider.testNodeHeapBytes()).getGbFrac();
        final long heapBasedRecoveries = Math.round(testNodeHeapGb * recoveriesPerHeapGb);

        assertThat(heapBasedRecoveries, greaterThanOrEqualTo(Math.round(1 * 1.5)));
        assertThat(heapBasedRecoveries, lessThanOrEqualTo(Math.round(31 * 1.5)));
    }

    public void testMasterSideRecoveryLimitsAreBounded() {
        for (final var mode : RecoveryThrottlingMode.values()) {
            final var settings = DefaultStatelessSettingsProvider.dataNodeRecoveryThrottlingSettings(mode, random());
            DataNodeRecoveryThrottlingSettings.validateMasterSideRecoveryLimits(Settings.builder().loadFromMap(settings).build());
        }
    }
}
