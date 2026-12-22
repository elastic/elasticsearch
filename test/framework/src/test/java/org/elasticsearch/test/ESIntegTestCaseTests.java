/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License, v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ESIntegTestCaseTests extends ESTestCase {
    public void testFailedClusterCloseIsRetriedOnlyAtSuiteTeardown() throws Exception {
        // Use mock clusters to drive the real lifecycle and control precisely when close fails.
        var failedCluster = mock(TestCluster.class);
        var nextCluster = mock(TestCluster.class);
        var failure = new IOException("simulated cluster close failure");
        var retryFailure = new IOException("simulated cluster retry failure");
        doThrow(failure).doThrow(retryFailure).doNothing().when(failedCluster).close();
        var testCase = new TestScopedCase(List.of(failedCluster, nextCluster));
        try (AutoCloseable teardown = () -> assertSame(retryFailure, expectThrows(IOException.class, ESIntegTestCase::afterClass))) {
            testCase.setupTestCluster();
            assertSame(failedCluster, ESIntegTestCase.cluster());
            when(failedCluster.size()).thenReturn(1);
            assertSame(failure, expectThrows(IOException.class, testCase::cleanUpCluster));
            verify(failedCluster).close();

            testCase.setupTestCluster();
            assertSame(nextCluster, ESIntegTestCase.cluster());
            testCase.cleanUpCluster();
            verify(failedCluster).close();
            verify(nextCluster).close();
        }
        try (AutoCloseable teardown = ESIntegTestCase::afterClass) {
            var laterCluster = mock(TestCluster.class);
            new TestScopedCase(List.of(laterCluster)).setupTestCluster();
            assertSame(laterCluster, ESIntegTestCase.cluster());
        }
        verify(failedCluster, times(2)).close();
    }

    @ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST)
    private static class TestScopedCase extends ESIntegTestCase {
        private final Iterator<TestCluster> testClusters;

        TestScopedCase(List<TestCluster> testClusters) {
            this.testClusters = testClusters.iterator();
        }

        @Override
        protected TestCluster buildTestCluster(Scope scope, long seed) {
            return testClusters.next();
        }

        // The mock cluster has no real state to check.
        @Override
        protected void ensureClusterSizeConsistency() {}

        @Override
        protected void ensureClusterStateConsistency() {}

        @Override
        protected void ensureClusterStateCanBeReadByNodeTool() {}
    }
}
