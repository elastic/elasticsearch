/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.ilm;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.downsample.DownsampleAction;
import org.elasticsearch.action.downsample.DownsampleConfig;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterStateObserver;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.LifecycleExecutionState;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.search.aggregations.bucket.histogram.DateHistogramInterval;

import java.util.Objects;

/**
 * ILM step that invokes the downsample action for an index using a {@link DateHistogramInterval}. The downsample
 * index name is retrieved from the lifecycle state {@link LifecycleExecutionState#downsampleIndexName()}
 * index. If a downsample index with the same name has been already successfully created, this step
 * will be skipped. If it exists but is not complete, the downsampling is resumed with the sampling method of the existing
 * downsample index, which might differ from the configured one if the policy was updated in the meantime.
 */
public class DownsampleStep extends AsyncActionStep {
    public static final String NAME = "rollup";
    private static final Logger LOGGER = LogManager.getLogger(DownsampleStep.class);

    private final DateHistogramInterval fixedInterval;
    private final TimeValue waitTimeout;
    private final DownsampleConfig.SamplingMethod samplingMethod;

    public DownsampleStep(
        final StepKey key,
        final StepKey nextStepKey,
        final DateHistogramInterval fixedInterval,
        final TimeValue waitTimeout,
        final DownsampleConfig.SamplingMethod samplingMethod,
        final Client client
    ) {
        super(key, nextStepKey, client);
        this.fixedInterval = fixedInterval;
        this.waitTimeout = waitTimeout;
        this.samplingMethod = samplingMethod;
    }

    @Override
    public boolean isRetryable() {
        return true;
    }

    @Override
    public void performAction(
        IndexMetadata indexMetadata,
        ProjectState currentState,
        ClusterStateObserver observer,
        ActionListener<Void> listener
    ) {
        LifecycleExecutionState lifecycleState = indexMetadata.getLifecycleExecutionState();
        if (lifecycleState.lifecycleDate() == null) {
            throw new IllegalStateException("source index [" + indexMetadata.getIndex().getName() + "] is missing lifecycle date");
        }

        final String policyName = indexMetadata.getLifecyclePolicyName();
        final String indexName = indexMetadata.getIndex().getName();
        final String downsampleIndexName = lifecycleState.downsampleIndexName();
        IndexMetadata downsampleIndexMetadata = currentState.metadata().index(downsampleIndexName);
        DownsampleConfig.SamplingMethod methodInUse = samplingMethod;
        if (downsampleIndexMetadata != null && DownsampleConfig.isTargetOfSource(downsampleIndexMetadata, indexMetadata.getIndex())) {
            IndexMetadata.DownsampleTaskStatus downsampleIndexStatus = IndexMetadata.INDEX_DOWNSAMPLE_STATUS.get(
                downsampleIndexMetadata.getSettings()
            );
            if (IndexMetadata.DownsampleTaskStatus.SUCCESS.equals(downsampleIndexStatus)) {
                // Downsample index has already been created with the generated name for this source index and its status is "success".
                // So we skip index downsample creation. If it belongs to another source index, we issue the request so the downsample
                // API fails and reports the conflict.
                LOGGER.info(
                    "skipping [{}] step for index [{}] as part of policy [{}] as the downsample index [{}] already exists",
                    DownsampleStep.NAME,
                    indexName,
                    policyName,
                    downsampleIndexName
                );
                listener.onResponse(null);
                return;
            }
            // The target already exists, so it has to be completed with the sampling method it was created with, even if the
            // policy has been updated since.
            DownsampleConfig.SamplingMethod targetSamplingMethod = DownsampleConfig.SamplingMethod.fromIndexMetadata(
                downsampleIndexMetadata
            );
            if (DownsampleConfig.SamplingMethod.getOrDefault(samplingMethod) != DownsampleConfig.SamplingMethod.getOrDefault(
                targetSamplingMethod
            )) {
                LOGGER.info(
                    "resuming [{}] step for index [{}] as part of policy [{}] with the sampling method [{}] of the existing downsample "
                        + "index [{}] instead of the configured [{}]",
                    DownsampleStep.NAME,
                    indexName,
                    policyName,
                    targetSamplingMethod,
                    downsampleIndexName,
                    DownsampleConfig.SamplingMethod.getOrDefault(samplingMethod)
                );
                methodInUse = targetSamplingMethod;
            }
        }
        performDownsampleIndex(
            currentState.projectId(),
            indexName,
            downsampleIndexName,
            methodInUse,
            listener.delegateFailureAndWrap((l, r) -> l.onResponse(r))
        );
    }

    void performDownsampleIndex(
        ProjectId projectId,
        String indexName,
        String downsampleIndexName,
        DownsampleConfig.SamplingMethod samplingMethod,
        ActionListener<Void> listener
    ) {
        DownsampleConfig config = new DownsampleConfig(fixedInterval, samplingMethod);
        DownsampleAction.Request request = new DownsampleAction.Request(
            TimeValue.MAX_VALUE,
            indexName,
            downsampleIndexName,
            waitTimeout,
            config
        );
        // Currently, DownsampleAction always acknowledges action was complete when no exceptions are thrown.
        getClient(projectId).execute(
            DownsampleAction.INSTANCE,
            request,
            listener.delegateFailureAndWrap((l, response) -> l.onResponse(null))
        );
    }

    public DateHistogramInterval getFixedInterval() {
        return fixedInterval;
    }

    public TimeValue getWaitTimeout() {
        return waitTimeout;
    }

    public DownsampleConfig.SamplingMethod getSamplingMethod() {
        return samplingMethod;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), fixedInterval, waitTimeout, samplingMethod);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null) {
            return false;
        }
        if (getClass() != obj.getClass()) {
            return false;
        }
        DownsampleStep other = (DownsampleStep) obj;
        return super.equals(obj)
            && Objects.equals(fixedInterval, other.fixedInterval)
            && Objects.equals(waitTimeout, other.waitTimeout)
            && Objects.equals(samplingMethod, other.samplingMethod);
    }

}
