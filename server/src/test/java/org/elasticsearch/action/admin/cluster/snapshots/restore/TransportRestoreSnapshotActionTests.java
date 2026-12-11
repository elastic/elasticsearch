/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.cluster.snapshots.restore;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.indices.SystemIndices.Feature.RestoreAuthorizationHandler;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.action.admin.cluster.snapshots.restore.TransportRestoreSnapshotAction.authorizeFeatureStates;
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
        // RestoreService rejects "none" combined with other feature states, after the hooks have run
        assertThat(names(request(randomBoolean(), "none", "feature_a")), containsInAnyOrder("feature_a"));
    }

    public void testAuthorizeFeatureStatesRunsEveryHookThenCompletesOnExecutor() {
        final AtomicInteger calls = new AtomicInteger();
        final List<RestoreAuthorizationHandler> handlers = List.of(l -> {
            calls.incrementAndGet();
            l.onResponse(null);
        }, l -> {
            calls.incrementAndGet();
            l.onResponse(null);
        });
        final List<Runnable> forked = new ArrayList<>();
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        authorizeFeatureStates(handlers.iterator(), forked::add, future);
        assertThat(calls.get(), equalTo(2));
        assertFalse(future.isDone());
        assertThat(forked.size(), equalTo(1));
        forked.get(0).run();
        future.actionGet();
    }

    public void testAuthorizeFeatureStatesStopsAtFirstFailure() {
        final RuntimeException failure = new IllegalStateException("denied");
        final boolean throwFailure = randomBoolean();
        final List<RestoreAuthorizationHandler> handlers = List.of(l -> {
            if (throwFailure) {
                throw failure;
            }
            l.onFailure(failure);
        }, l -> fail("hook after a failed hook must not run"));
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        authorizeFeatureStates(handlers.iterator(), r -> fail("must not proceed to the restore"), future);
        assertSame(failure, expectThrows(IllegalStateException.class, future::actionGet));
    }

    public void testAuthorizeFeatureStatesIgnoresHookCompletingTwice() {
        final List<RestoreAuthorizationHandler> handlers = List.of(l -> {
            l.onResponse(null);
            l.onResponse(null);
            l.onFailure(new IllegalStateException("late"));
        });
        final List<Runnable> forked = new ArrayList<>();
        final AtomicInteger completions = new AtomicInteger();
        authorizeFeatureStates(handlers.iterator(), forked::add, ActionListener.running(completions::incrementAndGet));
        assertThat(forked.size(), equalTo(1));
        forked.forEach(Runnable::run);
        assertThat(completions.get(), equalTo(1));
    }

    private List<String> names(RestoreSnapshotRequest request) {
        return requestedFeatureStates(request, systemIndices).stream().map(SystemIndices.Feature::getName).toList();
    }

    private static RestoreSnapshotRequest request(boolean includeGlobalState, String... featureStates) {
        return new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT, "repo", "snap").includeGlobalState(includeGlobalState)
            .featureStates(featureStates);
    }
}
