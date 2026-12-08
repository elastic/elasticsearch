/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.cluster.snapshots.restore;

import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.test.ESTestCase;

import java.util.List;

import static org.elasticsearch.action.admin.cluster.snapshots.restore.TransportRestoreSnapshotAction.requestedFeatureStates;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

public class TransportRestoreSnapshotActionTests extends ESTestCase {

    private final SystemIndices systemIndices = new SystemIndices(
        List.of(new SystemIndices.Feature("feature_a", "a", List.of()), new SystemIndices.Feature("feature_b", "b", List.of()))
    );

    public void testGlobalStateWithoutFeatureStatesRequestsAllFeatures() {
        assertThat(names(request(true)), equalTo(systemIndices.getFeatures().stream().map(SystemIndices.Feature::getName).toList()));
        assertThat(names(request(false)), empty());
    }

    public void testNoneRequestsNoFeatures() {
        assertThat(names(request(randomBoolean(), randomFrom("none", "NONE"))), empty());
    }

    public void testExplicitFeatureStates() {
        assertThat(names(request(randomBoolean(), "feature_a")), containsInAnyOrder("feature_a"));
        assertThat(names(request(randomBoolean(), "feature_a", "feature_b", "feature_a")), containsInAnyOrder("feature_a", "feature_b"));
        assertThat(names(request(randomBoolean(), "unknown", "feature_b")), containsInAnyOrder("feature_b"));
    }

    private List<String> names(RestoreSnapshotRequest request) {
        return requestedFeatureStates(request, systemIndices).stream().map(SystemIndices.Feature::getName).toList();
    }

    private static RestoreSnapshotRequest request(boolean includeGlobalState, String... featureStates) {
        return new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT, "repo", "snap").includeGlobalState(includeGlobalState)
            .featureStates(featureStates);
    }
}
