/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.transform.transforms;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.UnavailableShardsException;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.MetadataIndexStateService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.script.ScriptException;
import org.elasticsearch.snapshots.ShardRestoringException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.transform.transforms.SettingsConfig;
import org.elasticsearch.xpack.core.transform.transforms.TransformTaskState;
import org.elasticsearch.xpack.transform.notifications.MockTransformAuditor;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static java.util.Collections.singletonList;

public class TransformFailureHandlerTests extends ESTestCase {

    static class MockTransformContextListener implements TransformContext.Listener {

        private boolean failed = false;
        private int failureCountChangedCounter = 0;

        public void reset() {
            failed = false;
            failureCountChangedCounter = 0;
        }

        @Override
        public void shutdown() {

        }

        @Override
        public void failureCountChanged() {
            failureCountChangedCounter++;
        }

        @Override
        public void fail(Throwable exception, String failureMessage, ActionListener<Void> listener) {
            failed = true;
        }

        public boolean getFailed() {
            return failed;
        }

        public int getFailureCountChangedCounter() {
            return failureCountChangedCounter;
        }
    }

    public void testHandleIndexerFailure_CircuitBreakingExceptionNewPageSizeLessThanMinimumPageSize() {
        var e = new CircuitBreakingException(randomAlphaOfLength(10), 1, 0, randomFrom(CircuitBreaker.Durability.values()));
        assertRetryIfUnattendedOtherwiseFail(e);
    }

    public void testHandleIndexerFailure_CircuitBreakingExceptionNewPageSizeNotLessThanMinimumPageSize() {
        var e = new CircuitBreakingException(randomAlphaOfLength(10), 1, 1, randomFrom(CircuitBreaker.Durability.values()));

        List.of(true, false).forEach((unattended) -> { assertNoFailureAndContextPageSizeSet(e, unattended, 365); });
    }

    public void testHandleIndexerFailure_ScriptException() {
        var e = new ScriptException(
            randomAlphaOfLength(10),
            new ArithmeticException(randomAlphaOfLength(10)),
            singletonList(randomAlphaOfLength(10)),
            randomAlphaOfLength(10),
            randomAlphaOfLength(10)
        );
        assertRetryIfUnattendedOtherwiseFail(e);
    }

    public void testHandleIndexerFailure_BulkIndexExceptionWrappingClusterBlockException() {
        final BulkIndexingException bulkIndexingException = new BulkIndexingException(
            randomAlphaOfLength(10),
            new ClusterBlockException(Map.of("test-index", Set.of(MetadataIndexStateService.INDEX_CLOSED_BLOCK))),
            randomBoolean()
        );

        List.of(true, false).forEach((unattended) -> { assertUncountedRetry(bulkIndexingException, unattended, true); });
    }

    public void testHandleIndexerFailure_IrrecoverableBulkIndexException() {
        final BulkIndexingException e = new BulkIndexingException(
            randomAlphaOfLength(10),
            new ElasticsearchStatusException(randomAlphaOfLength(10), RestStatus.INTERNAL_SERVER_ERROR),
            true
        );
        assertRetryIfUnattendedOtherwiseFail(e);
    }

    public void testHandleIndexerFailure_RecoverableBulkIndexException() {
        final BulkIndexingException bulkIndexingException = new BulkIndexingException(
            randomAlphaOfLength(10),
            new ElasticsearchStatusException(randomAlphaOfLength(10), RestStatus.INTERNAL_SERVER_ERROR),
            false
        );

        List.of(true, false).forEach((unattended) -> { assertRetry(bulkIndexingException, unattended); });
    }

    public void testHandleIndexerFailure_ClusterBlockException() {
        List.of(true, false).forEach((unattended) -> {
            assertRetry(
                new ClusterBlockException(Map.of(randomAlphaOfLength(10), Set.of(MetadataIndexStateService.INDEX_CLOSED_BLOCK))),
                unattended
            );
        });
    }

    public void testHandleIndexerFailure_SearchPhaseExecutionExceptionWithNoShardSearchFailures() {
        List.of(true, false).forEach((unattended) -> {
            assertRetry(
                new SearchPhaseExecutionException(randomAlphaOfLength(10), randomAlphaOfLength(10), ShardSearchFailure.EMPTY_ARRAY),
                unattended
            );
        });
    }

    public void testHandleIndexerFailure_SearchPhaseExecutionExceptionWithShardSearchFailures() {
        List.of(true, false).forEach((unattended) -> {
            assertRetry(
                new SearchPhaseExecutionException(
                    randomAlphaOfLength(10),
                    randomAlphaOfLength(10),
                    new ShardSearchFailure[] { new ShardSearchFailure(new Exception()) }
                ),
                unattended
            );
        });
    }

    public void testHandleIndexerFailure_RecoverableElasticsearchException() {
        List.of(true, false).forEach((unattended) -> {
            assertRetry(new ElasticsearchStatusException(randomAlphaOfLength(10), RestStatus.INTERNAL_SERVER_ERROR), unattended);
        });
    }

    public void testHandleIndexerFailure_IrrecoverableElasticsearchException() {
        var e = new ElasticsearchStatusException(randomAlphaOfLength(10), RestStatus.NOT_FOUND);
        assertRetryIfUnattendedOtherwiseFail(e);
    }

    public void testHandleIndexerFailure_TransientAuthorizationFailure() {
        // A 403 (or 401) ElasticsearchSecurityException can be transient in serverless: during cluster-membership
        // churn the .security index is briefly unresolvable on the transform node, so role resolution returns empty
        // and the bulk write is denied. This is retried (bounded by num_failure_retries) rather than failing the
        // transform immediately; in unattended mode it retries indefinitely.
        List.of(true, false).forEach((unattended) -> {
            assertRetry(
                new ElasticsearchSecurityException(
                    "action [indices:data/write/bulk] is unauthorized for cloud API key [key] with effective roles []",
                    RestStatus.FORBIDDEN
                ),
                unattended
            );
        });
    }

    public void testHandleIndexerFailure_IllegalArgumentException() {
        var e = new IllegalArgumentException(randomAlphaOfLength(10));
        assertRetryIfUnattendedOtherwiseFail(e);
    }

    public void testHandleIndexerFailure_UnexpectedException() {
        List.of(true, false).forEach((unattended) -> { assertRetry(new Exception(), unattended); });
    }

    /**
     * A bulk write that fails with a 503 because a destination shard is unavailable is a counted retry: the transform fails once
     * {@code num_failure_retries} is used up, unless it is unattended.
     */
    public void testHandleIndexerFailure_BulkIndexExceptionWrappingUnavailableShardsException() {
        final BulkIndexingException bulkIndexingException = new BulkIndexingException(
            randomAlphaOfLength(10),
            new UnavailableShardsException(new ShardId("dest_index", "uuid", 0), "primary shard is not active"),
            false
        );

        List.of(true, false).forEach((unattended) -> { assertRetry(bulkIndexingException, unattended); });
    }

    /**
     * A shard that is being restored is waited for: the run is an uncounted retry, so the transform keeps retrying through the restore
     * instead of failing once {@code num_failure_retries} is used up, whether or not it is unattended.
     */
    public void testHandleIndexerFailure_ShardRestoringException() {
        assertWaitsForRestore(new ShardRestoringException(randomAlphaOfLength(10), randomUUID()));
    }

    /**
     * The restore as the failure of a shard, which is how a search reports it when it gets as far as asking the shards.
     */
    public void testHandleIndexerFailure_ShardRestoringExceptionWrappedInSearchPhaseExecutionException() {
        assertWaitsForRestore(
            new SearchPhaseExecutionException(
                randomAlphaOfLength(10),
                randomAlphaOfLength(10),
                new ShardSearchFailure[] { new ShardSearchFailure(new ShardRestoringException(randomAlphaOfLength(10), randomUUID())) }
            )
        );
    }

    /**
     * The restore as the cause of a search failure that has no shard failures, inside the failure of the phase that ran the check. This
     * is how a search that is rejected for its missing shards reports it, which is the only way a stateless cluster does: there the
     * restoring shard has no copy to ask.
     */
    public void testHandleIndexerFailure_ShardRestoringExceptionAsCauseOfSearchPhaseExecutionException() {
        assertWaitsForRestore(
            new SearchPhaseExecutionException(
                "query",
                "",
                new SearchPhaseExecutionException(
                    "query",
                    "Search rejected due to missing shards",
                    new ShardRestoringException(randomAlphaOfLength(10), randomUUID()),
                    ShardSearchFailure.EMPTY_ARRAY
                ),
                ShardSearchFailure.EMPTY_ARRAY
            )
        );
    }

    /**
     * The restore behind the exception that a failure to retrieve a checkpoint is wrapped in.
     */
    public void testHandleIndexerFailure_ShardRestoringExceptionWrappedInRuntimeException() {
        assertWaitsForRestore(
            new RuntimeException(
                "Failed to retrieve checkpoint due to: " + randomAlphaOfLength(10),
                new ShardRestoringException(randomAlphaOfLength(10), randomUUID())
            )
        );
    }

    /**
     * On the bulk path it is waited for in the same way. Unlike a {@link ClusterBlockException}, a restore sets no cluster block on the
     * destination index, so the transform must not be marked as waiting for an index block to be removed.
     */
    public void testHandleIndexerFailure_BulkIndexExceptionWrappingShardRestoringException() {
        assertWaitsForRestore(
            new BulkIndexingException(
                randomAlphaOfLength(10),
                new ShardRestoringException(randomAlphaOfLength(10), randomUUID()),
                randomBoolean()
            )
        );
    }

    /**
     * A failure that is not a restore ends the wait, and is counted as it always was.
     */
    public void testHandleIndexerFailure_OtherFailureEndsTheWaitForARestore() {
        SettingsConfig settings = new SettingsConfig.Builder().setNumFailureRetries(2).build();
        MockTransformContextListener contextListener = new MockTransformContextListener();
        TransformContext context = new TransformContext(TransformTaskState.STARTED, "", 0, contextListener);
        TransformFailureHandler handler = new TransformFailureHandler(
            MockTransformAuditor.createMockAuditor(),
            context,
            randomAlphaOfLength(10)
        );

        assertNoFailure(handler, new ShardRestoringException(randomAlphaOfLength(10), randomUUID()), contextListener, settings, false);
        assertEquals(1, context.getRestoreWaitCount());

        assertNoFailure(handler, new Exception(), contextListener, settings, true);
        assertEquals(0, context.getRestoreWaitCount());
        assertNull(context.getLastRestoreWaitFailure());
        assertEquals(1, context.getFailureCount());
    }

    /**
     * A restore that starts after failures have been counted does not clear them: the transform cannot tell whether they still apply
     * until a run succeeds. The count is neither reset nor added to by the wait, and counting carries on from it afterwards.
     */
    public void testHandleIndexerFailure_WaitForARestoreKeepsCountedFailures() {
        SettingsConfig settings = new SettingsConfig.Builder().setNumFailureRetries(2).build();
        MockTransformContextListener contextListener = new MockTransformContextListener();
        TransformContext context = new TransformContext(TransformTaskState.STARTED, "", 0, contextListener);
        TransformFailureHandler handler = new TransformFailureHandler(
            MockTransformAuditor.createMockAuditor(),
            context,
            randomAlphaOfLength(10)
        );

        Exception earlierFailure = new Exception("earlier failure");
        assertNoFailure(handler, earlierFailure, contextListener, settings, true);
        assertEquals(1, context.getFailureCount());

        for (int run = 1; run <= 5; run++) {
            assertNoFailure(handler, new ShardRestoringException(randomAlphaOfLength(10), randomUUID()), contextListener, settings, false);
            assertEquals(run, context.getRestoreWaitCount());
            assertEquals(1, context.getFailureCount());
            assertSame(earlierFailure, context.getLastFailure());
        }

        assertNoFailure(handler, new Exception("later failure"), contextListener, settings, true);
        assertEquals(0, context.getRestoreWaitCount());
        assertEquals(2, context.getFailureCount());
    }

    private void assertRetryIfUnattendedOtherwiseFail(Exception e) {
        List.of(true, false).forEach((unattended) -> {
            if (unattended) {
                assertRetry(e, unattended);
            } else {
                assertFailure(e);
            }
        });
    }

    private void assertRetry(Exception e, boolean unattended) {
        String transformId = randomAlphaOfLength(10);
        SettingsConfig settings = new SettingsConfig.Builder().setNumFailureRetries(2).setUnattended(unattended).build();

        MockTransformAuditor auditor = MockTransformAuditor.createMockAuditor();
        MockTransformContextListener contextListener = new MockTransformContextListener();
        TransformContext context = new TransformContext(TransformTaskState.STARTED, "", 0, contextListener);
        context.setPageSize(500);

        TransformFailureHandler handler = new TransformFailureHandler(auditor, context, transformId);

        assertNoFailure(handler, e, contextListener, settings, true);
        assertNoFailure(handler, e, contextListener, settings, true);
        if (unattended) {
            assertNoFailure(handler, e, contextListener, settings, true);
        } else {
            // fail after max retry attempts reached
            assertFailure(handler, e, contextListener, settings, true);
        }
    }

    /**
     * Asserts that the failure is retried without counting against {@code num_failure_retries}, so the transform never fails, and
     * that the transform is (or is not) marked as waiting for an index block to be removed.
     */
    private void assertUncountedRetry(Exception e, boolean unattended, boolean expectWaitingForIndexToUnblock) {
        String transformId = randomAlphaOfLength(10);
        SettingsConfig settings = new SettingsConfig.Builder().setNumFailureRetries(2).setUnattended(unattended).build();

        MockTransformAuditor auditor = MockTransformAuditor.createMockAuditor();
        MockTransformContextListener contextListener = new MockTransformContextListener();
        TransformContext context = new TransformContext(TransformTaskState.STARTED, "", 0, contextListener);
        context.setPageSize(500);

        TransformFailureHandler handler = new TransformFailureHandler(auditor, context, transformId);

        assertNoFailure(handler, e, contextListener, settings, false);
        assertNoFailure(handler, e, contextListener, settings, false);
        assertNoFailure(handler, e, contextListener, settings, false);
        assertEquals(expectWaitingForIndexToUnblock, context.isWaitingForIndexToUnblock());
    }

    /**
     * Asserts that the failure is treated as a wait for a restore: retried for more runs than {@code num_failure_retries} allows without
     * counting against it, recorded on the context for the transform's health, and not mistaken for a blocked destination index.
     */
    private void assertWaitsForRestore(Exception e) {
        List.of(true, false).forEach((unattended) -> {
            SettingsConfig settings = new SettingsConfig.Builder().setNumFailureRetries(2).setUnattended(unattended).build();
            MockTransformContextListener contextListener = new MockTransformContextListener();
            TransformContext context = new TransformContext(TransformTaskState.STARTED, "", 0, contextListener);
            context.setPageSize(500);
            TransformFailureHandler handler = new TransformFailureHandler(
                MockTransformAuditor.createMockAuditor(),
                context,
                randomAlphaOfLength(10)
            );

            for (int run = 1; run <= 5; run++) {
                assertNoFailure(handler, e, contextListener, settings, false);
                assertEquals(run, context.getRestoreWaitCount());
            }
            assertEquals(0, context.getFailureCount());
            assertNotNull(context.getLastRestoreWaitFailure());
            assertNotNull(context.getRestoreWaitStartTime());
            assertFalse(context.isWaitingForIndexToUnblock());
        });
    }

    private void assertFailure(Exception e) {
        String transformId = randomAlphaOfLength(10);
        SettingsConfig settings = new SettingsConfig.Builder().setNumFailureRetries(2).build();

        MockTransformAuditor auditor = MockTransformAuditor.createMockAuditor();
        MockTransformContextListener contextListener = new MockTransformContextListener();
        TransformContext context = new TransformContext(TransformTaskState.STARTED, "", 0, contextListener);
        context.setPageSize(500);

        TransformFailureHandler handler = new TransformFailureHandler(auditor, context, transformId);

        assertFailure(handler, e, contextListener, settings, false);
    }

    private void assertNoFailure(
        TransformFailureHandler handler,
        Exception e,
        MockTransformContextListener mockTransformContextListener,
        SettingsConfig settings,
        boolean failureCountIncremented
    ) {
        handler.handleIndexerFailure(e, settings);
        assertFalse(mockTransformContextListener.getFailed());
        assertEquals(failureCountIncremented ? 1 : 0, mockTransformContextListener.getFailureCountChangedCounter());
        mockTransformContextListener.reset();
    }

    private void assertNoFailureAndContextPageSizeSet(Exception e, boolean unattended, int newPageSize) {
        String transformId = randomAlphaOfLength(10);
        SettingsConfig settings = new SettingsConfig.Builder().setNumFailureRetries(2).setUnattended(unattended).build();

        MockTransformAuditor auditor = MockTransformAuditor.createMockAuditor();
        MockTransformContextListener contextListener = new MockTransformContextListener();
        TransformContext context = new TransformContext(TransformTaskState.STARTED, "", 0, contextListener);
        context.setPageSize(500);

        TransformFailureHandler handler = new TransformFailureHandler(auditor, context, transformId);

        handler.handleIndexerFailure(e, settings);
        assertFalse(contextListener.getFailed());
        assertEquals(0, contextListener.getFailureCountChangedCounter());
        assertEquals(newPageSize, context.getPageSize());
        contextListener.reset();
    }

    private void assertFailure(
        TransformFailureHandler handler,
        Exception e,
        MockTransformContextListener mockTransformContextListener,
        SettingsConfig settings,
        boolean failureCountChanged
    ) {
        handler.handleIndexerFailure(e, settings);
        assertTrue(mockTransformContextListener.getFailed());
        assertEquals(failureCountChanged ? 1 : 0, mockTransformContextListener.getFailureCountChangedCounter());
        mockTransformContextListener.reset();
    }

}
