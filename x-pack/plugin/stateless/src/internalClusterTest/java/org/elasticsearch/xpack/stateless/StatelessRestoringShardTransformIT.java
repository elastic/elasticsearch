/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.core.transform.action.PreviewTransformAction;
import org.elasticsearch.xpack.core.transform.action.PutTransformAction;
import org.elasticsearch.xpack.core.transform.action.StartTransformAction;
import org.elasticsearch.xpack.core.transform.transforms.DestConfig;
import org.elasticsearch.xpack.core.transform.transforms.QueryConfig;
import org.elasticsearch.xpack.core.transform.transforms.SourceConfig;
import org.elasticsearch.xpack.core.transform.transforms.TransformConfig;
import org.elasticsearch.xpack.core.transform.transforms.latest.LatestConfig;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * The transform APIs that read the source index when they are called, on a stateless cluster, while that index is being restored from a
 * snapshot: preview, and put and start with their validation. A restore that asks for its shards to be reported makes them fail with a
 * 403; one that does not leaves them failing with a 503.
 *
 * <p>What a transform that is already running does when its source is restored over is not covered here.
 */
public class StatelessRestoringShardTransformIT extends AbstractStatelessTransformRestoringShardIT {

    private static final String TRANSFORM_ID = "restoring-shard-transform";
    private static final String DEST_INDEX = "restoring-shard-transform-dest";

    private static TransformConfig transformConfig() {
        return TransformConfig.builder()
            .setId(TRANSFORM_ID)
            .setSource(new SourceConfig(new String[] { RESTORED_INDEX }, QueryConfig.matchAll(), Map.of(), null))
            .setDest(new DestConfig(DEST_INDEX, null, null))
            .setLatestConfig(new LatestConfig(List.of("field"), "field"))
            .build();
    }

    private static Exception failure(ActionFuture<?> future) {
        return expectThrows(Exception.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
    }

    /**
     * Put and start validate the source with a search and fold its failure into a validation error: a 400 whose message carries only the
     * status of the search failure, not its cause. The restore therefore shows in the status the message names, which is the only thing
     * the flag changes, and the request fails with a 400 whichever way the restore was started.
     */
    private static void assertValidationFailure(Exception e, RestStatus searchStatus) {
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString("Failed to test query, received status: " + searchStatus));
    }

    // _transform/_preview

    private static ActionFuture<?> preview() {
        return client().execute(
            PreviewTransformAction.INSTANCE,
            new PreviewTransformAction.Request(transformConfig(), TEST_REQUEST_TIMEOUT, false)
        );
    }

    public void testPreviewFailsWithShardRestoring() throws Exception {
        whileRestoring(true, restoreUuid -> assertShardRestoringException(failure(preview()), restoreUuid));
    }

    public void testPreviewFailsWithServiceUnavailableWhenTheRestoreDoesNotReportItsShards() throws Exception {
        whileRestoring(false, restoreUuid -> assertServiceUnavailableException(failure(preview())));
    }

    // PUT _transform/{id}, which validates the source unless the validation is deferred

    private static ActionFuture<?> put() {
        return client().execute(
            PutTransformAction.INSTANCE,
            new PutTransformAction.Request(transformConfig(), false, TEST_REQUEST_TIMEOUT)
        );
    }

    public void testPutFailsWithShardRestoring() throws Exception {
        whileRestoring(true, restoreUuid -> assertValidationFailure(failure(put()), RestStatus.FORBIDDEN));
    }

    public void testPutFailsWithServiceUnavailableWhenTheRestoreDoesNotReportItsShards() throws Exception {
        whileRestoring(false, restoreUuid -> assertValidationFailure(failure(put()), RestStatus.SERVICE_UNAVAILABLE));
    }

    // POST _transform/{id}/_start, which always validates the source, even for a transform put with its validation deferred

    private static ActionFuture<?> start() {
        client().execute(PutTransformAction.INSTANCE, new PutTransformAction.Request(transformConfig(), true, TEST_REQUEST_TIMEOUT))
            .actionGet(TEST_REQUEST_TIMEOUT);
        return client().execute(StartTransformAction.INSTANCE, new StartTransformAction.Request(TRANSFORM_ID, null, TEST_REQUEST_TIMEOUT));
    }

    public void testStartFailsWithShardRestoring() throws Exception {
        whileRestoring(true, restoreUuid -> assertValidationFailure(failure(start()), RestStatus.FORBIDDEN));
    }

    public void testStartFailsWithServiceUnavailableWhenTheRestoreDoesNotReportItsShards() throws Exception {
        whileRestoring(false, restoreUuid -> assertValidationFailure(failure(start()), RestStatus.SERVICE_UNAVAILABLE));
    }
}
