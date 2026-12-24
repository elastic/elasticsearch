/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.license.RemoteClusterLicenseChecker;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedJobValidator;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;
import org.elasticsearch.xpack.core.ml.utils.ExceptionsHelper;
import org.elasticsearch.xpack.core.security.cloud.CloudCredentialManager;
import org.elasticsearch.xpack.core.security.cloud.PersistedCloudCredential;
import org.elasticsearch.xpack.ml.action.datafeed.TransportStartDatafeedAction;
import org.elasticsearch.xpack.ml.annotations.AnnotationPersister;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataDetector;
import org.elasticsearch.xpack.ml.datafeed.delayeddatacheck.DelayedDataDetectorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;
import org.elasticsearch.xpack.ml.job.persistence.JobResultsPersister;
import org.elasticsearch.xpack.ml.job.persistence.RestartTimeInfo;
import org.elasticsearch.xpack.ml.notifications.AnomalyDetectionAuditor;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.Semaphore;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.ml.MachineLearning.CCS_STABILIZATION_CYCLES;
import static org.elasticsearch.xpack.ml.MachineLearning.CCS_STABILIZATION_FLOOR;
import static org.elasticsearch.xpack.ml.MachineLearning.DELAYED_DATA_CHECK_FREQ;

public class DatafeedJobBuilder {

    // A lag of a shared ingest pipeline must not start a query_delay measurement in all datafeeds of the node at once.
    private static final int MAX_QUERY_DELAY_MEASUREMENTS_PER_NODE = 2;

    private final Client client;
    private final NamedXContentRegistry xContentRegistry;
    private final AnomalyDetectionAuditor auditor;
    private final AnnotationPersister annotationPersister;
    private final Supplier<Long> currentTimeSupplier;
    private final JobResultsPersister jobResultsPersister;
    private final boolean remoteClusterClient;
    private final ClusterService clusterService;
    private final CrossProjectModeDecider crossProjectModeDecider;
    // Supplied lazily because the real serverless CloudCredentialManager is installed via SPI
    // after MachineLearning.createComponents() runs. Eager capture would freeze a Noop value
    // here and silently strip the cloud token from the datafeed runner's field_caps probe.
    private final Supplier<CloudCredentialManager> cloudCredentialManagerSupplier;
    private final DatafeedSearchTelemetry searchTelemetry;
    // One builder runs on each node, so its permits are the node's.
    private final Semaphore queryDelayMeasurementPermits = new Semaphore(MAX_QUERY_DELAY_MEASUREMENTS_PER_NODE);

    private volatile long delayedDataCheckFreq;
    private volatile int ccsStabilizationCycles;
    private volatile long ccsStabilizationFloorMs;

    public DatafeedJobBuilder(
        Client client,
        NamedXContentRegistry xContentRegistry,
        AnomalyDetectionAuditor auditor,
        AnnotationPersister annotationPersister,
        Supplier<Long> currentTimeSupplier,
        JobResultsPersister jobResultsPersister,
        Settings settings,
        ClusterService clusterService,
        Supplier<CloudCredentialManager> cloudCredentialManagerSupplier,
        DatafeedSearchTelemetry searchTelemetry
    ) {
        this.client = client;
        this.xContentRegistry = Objects.requireNonNull(xContentRegistry);
        this.auditor = Objects.requireNonNull(auditor);
        this.annotationPersister = Objects.requireNonNull(annotationPersister);
        this.currentTimeSupplier = Objects.requireNonNull(currentTimeSupplier);
        this.jobResultsPersister = Objects.requireNonNull(jobResultsPersister);
        this.remoteClusterClient = DiscoveryNode.isRemoteClusterClient(settings);
        this.delayedDataCheckFreq = DELAYED_DATA_CHECK_FREQ.get(settings).millis();
        this.ccsStabilizationCycles = CCS_STABILIZATION_CYCLES.get(settings);
        this.ccsStabilizationFloorMs = CCS_STABILIZATION_FLOOR.get(settings).millis();
        this.clusterService = Objects.requireNonNull(clusterService);
        this.crossProjectModeDecider = new CrossProjectModeDecider(settings);
        this.cloudCredentialManagerSupplier = Objects.requireNonNull(cloudCredentialManagerSupplier);
        this.searchTelemetry = Objects.requireNonNull(searchTelemetry);
        clusterService.getClusterSettings().addSettingsUpdateConsumer(DELAYED_DATA_CHECK_FREQ, this::setDelayedDataCheckFreq);
        clusterService.getClusterSettings().addSettingsUpdateConsumer(CCS_STABILIZATION_CYCLES, v -> this.ccsStabilizationCycles = v);
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(CCS_STABILIZATION_FLOOR, v -> this.ccsStabilizationFloorMs = v.millis());
    }

    private static long latestRecordTimeMs(RestartTimeInfo restartTimeInfo) {
        return restartTimeInfo.getLatestRecordTimeMs() == null ? -1 : restartTimeInfo.getLatestRecordTimeMs();
    }

    private static long latencyMs(Job job) {
        TimeValue latency = job.getAnalysisConfig().getLatency();
        return latency == null ? 0 : latency.millis();
    }

    private static long latestFinalBucketEndMs(Job job, RestartTimeInfo restartTimeInfo) {
        return restartTimeInfo.getLatestFinalBucketTimeMs() == null
            ? -1
            : restartTimeInfo.getLatestFinalBucketTimeMs() + job.getAnalysisConfig().getBucketSpan().millis() - 1;
    }

    /**
     * Maps the latest posted record time to the last time the datafeed has fully read. Rows of a bucketed ES|QL query carry the bucket
     * start, so the whole bucket of the DESCRIBE interval has been posted.
     */
    private static LongUnaryOperator lastEndTimeForRecord(DataExtractorFactory dataExtractorFactory) {
        long bucketMs = dataExtractorFactory.timeBucketMillis();
        if (bucketMs <= 0) {
            return LongUnaryOperator.identity();
        }
        return recordMs -> recordMs + bucketMs - 1;
    }

    private void setDelayedDataCheckFreq(TimeValue value) {
        this.delayedDataCheckFreq = value.millis();
    }

    void build(TransportStartDatafeedAction.DatafeedTask task, DatafeedContext context, ActionListener<DatafeedJob> listener) {
        final ParentTaskAssigningClient parentTaskAssigningClient = new ParentTaskAssigningClient(client, clusterService.localNode(), task);
        final DatafeedConfig datafeedConfig = context.datafeedConfig();
        final Job job = context.job();
        final long latestFinalBucketEndMs = latestFinalBucketEndMs(job, context.restartTimeInfo());
        final DatafeedTimingStatsReporter timingStatsReporter = new DatafeedTimingStatsReporter(
            context.timingStats(),
            jobResultsPersister::persistDatafeedTimingStats
        );

        if (failListenerOnPreflightValidation(task, datafeedConfig, job, listener)) {
            return;
        }

        // if we had created a datafeed when the feature flag was enabled, but we disabled the feature flag
        // then verify that this datafeed does not use CPS features
        var validationException = datafeedConfig.validateNoCrossProjectWhenCrossProjectIsDisabled(crossProjectModeDecider, null);

        if (validationException != null) {
            listener.onFailure(validationException);
            return;
        }

        // Apply cross-project search mode to IndicesOptions before creating the factory
        DatafeedConfig effectiveDatafeedConfig = DatafeedConfig.withCrossProjectModeIfEnabled(
            datafeedConfig,
            crossProjectModeDecider,
            datafeedConfig.getCloudInternalCredential() != null
        );
        PersistedCloudCredential cloudCredential = effectiveDatafeedConfig.getCloudInternalCredential();
        String cloudCredentialId = cloudCredential != null ? cloudCredential.id() : null;

        ActionListener<DataExtractorFactory> dataExtractorFactoryHandler = ActionListener.wrap(dataExtractorFactory -> {
            finishBuildWithExtractorFactory(
                context,
                listener,
                datafeedConfig,
                job,
                effectiveDatafeedConfig,
                parentTaskAssigningClient,
                cloudCredentialId,
                latestFinalBucketEndMs,
                timingStatsReporter,
                dataExtractorFactory
            );
        }, e -> {
            Exception enriched = DatafeedProjectRoutingDiagnostics.enrichIfNoMatchingProject(
                datafeedConfig.getId(),
                e,
                DatafeedProjectRoutingDiagnostics.Action.RUN
            );
            auditor.error(job.getId(), enriched.getMessage());
            listener.onFailure(enriched);
        });

        DataExtractorFactory.create(
            parentTaskAssigningClient,
            cloudCredentialManagerSupplier.get(),
            effectiveDatafeedConfig,
            null,
            job,
            xContentRegistry,
            timingStatsReporter,
            searchTelemetry,
            dataExtractorFactoryHandler
        );
    }

    /**
     * Same validation path as {@link #build} but supplies an extractor factory synchronously (same-package unit tests).
     */
    void buildWithExtractorFactory(
        TransportStartDatafeedAction.DatafeedTask task,
        DatafeedContext context,
        DataExtractorFactory dataExtractorFactory,
        ActionListener<DatafeedJob> listener
    ) {
        final ParentTaskAssigningClient parentTaskAssigningClient = new ParentTaskAssigningClient(client, clusterService.localNode(), task);
        final DatafeedConfig datafeedConfig = context.datafeedConfig();
        final Job job = context.job();
        final long latestFinalBucketEndMs = latestFinalBucketEndMs(job, context.restartTimeInfo());
        final DatafeedTimingStatsReporter timingStatsReporter = new DatafeedTimingStatsReporter(
            context.timingStats(),
            jobResultsPersister::persistDatafeedTimingStats
        );
        if (failListenerOnPreflightValidation(task, datafeedConfig, job, listener)) {
            return;
        }
        var validationException = datafeedConfig.validateNoCrossProjectWhenCrossProjectIsDisabled(crossProjectModeDecider, null);
        if (validationException != null) {
            listener.onFailure(validationException);
            return;
        }
        DatafeedConfig effectiveDatafeedConfig = DatafeedConfig.withCrossProjectModeIfEnabled(
            datafeedConfig,
            crossProjectModeDecider,
            datafeedConfig.getCloudInternalCredential() != null
        );
        PersistedCloudCredential cloudCredential = effectiveDatafeedConfig.getCloudInternalCredential();
        String cloudCredentialId = cloudCredential != null ? cloudCredential.id() : null;
        finishBuildWithExtractorFactory(
            context,
            listener,
            datafeedConfig,
            job,
            effectiveDatafeedConfig,
            parentTaskAssigningClient,
            cloudCredentialId,
            latestFinalBucketEndMs,
            timingStatsReporter,
            dataExtractorFactory
        );
    }

    private void finishBuildWithExtractorFactory(
        DatafeedContext context,
        ActionListener<DatafeedJob> listener,
        DatafeedConfig datafeedConfig,
        Job job,
        DatafeedConfig effectiveDatafeedConfig,
        ParentTaskAssigningClient parentTaskAssigningClient,
        String cloudCredentialId,
        long latestFinalBucketEndMs,
        DatafeedTimingStatsReporter timingStatsReporter,
        DataExtractorFactory dataExtractorFactory
    ) {
        final long latestRecordTimeMs = latestRecordTimeMs(context.restartTimeInfo());
        TimeValue frequency = datafeedConfig.getFrequencyOrDefault(
            job.getAnalysisConfig().getBucketSpan(),
            xContentRegistry,
            dataExtractorFactory.timeBucketMillis()
        );
        TimeValue queryDelay = datafeedConfig.getQueryDelay();
        DelayedDataDetector delayedDataDetector = DelayedDataDetectorFactory.buildDetector(
            job,
            effectiveDatafeedConfig,
            parentTaskAssigningClient,
            xContentRegistry
        );
        CrossClusterSearchStats crossClusterSearchStats = new CrossClusterSearchStats(
            () -> java.time.Instant.ofEpochMilli(currentTimeSupplier.get()),
            ccsStabilizationCycles,
            java.time.Duration.ofMillis(ccsStabilizationFloorMs)
        );
        DatafeedJob datafeedJob = new DatafeedJob(
            datafeedConfig.getId(),
            job.getId(),
            cloudCredentialId,
            buildDataDescription(job),
            frequency.millis(),
            queryDelay.millis(),
            dataExtractorFactory,
            timingStatsReporter,
            parentTaskAssigningClient,
            auditor,
            annotationPersister,
            currentTimeSupplier,
            delayedDataDetector,
            DelayedDataDetectorFactory.buildQueryDelayMeasurement(
                job,
                effectiveDatafeedConfig,
                frequency.millis(),
                parentTaskAssigningClient,
                xContentRegistry,
                queryDelayMeasurementPermits
            ),
            datafeedConfig.getMaxEmptySearches(),
            datafeedConfig.getMaxConsecutiveExtractionFailures(),
            latestFinalBucketEndMs,
            latestRecordTimeMs,
            context.restartTimeInfo().haveSeenDataPreviously(),
            delayedDataCheckFreq,
            crossClusterSearchStats,
            lastEndTimeForRecord(dataExtractorFactory),
            // Only ES|QL datafeeds skip long empty gaps for now. Search-query datafeeds get the same fix in #167833.
            datafeedConfig.getEsqlQuery() != null,
            job.getAnalysisConfig().getBucketSpan().millis(),
            latencyMs(job)
        );
        listener.onResponse(datafeedJob);
    }

    private boolean failListenerOnPreflightValidation(
        TransportStartDatafeedAction.DatafeedTask task,
        DatafeedConfig datafeedConfig,
        Job job,
        ActionListener<DatafeedJob> listener
    ) {
        try {
            checkRemoteIndicesAreAvailable(task, datafeedConfig);
            DatafeedJobValidator.validate(datafeedConfig, job, xContentRegistry);
        } catch (ElasticsearchException e) {
            // The start API tells users to check the job audit messages when the task disappears, so record the cause here
            auditor.error(job.getId(), "Datafeed start validation failed: " + e.getMessage());
            listener.onFailure(e);
            return true;
        }
        return false;
    }

    // visible for testing
    void checkRemoteIndicesAreAvailable(TransportStartDatafeedAction.DatafeedTask task, DatafeedConfig datafeedConfig) {
        if (remoteClusterClient == false) {
            // ES|QL sources are not in the config: the master stores the probed remote sources in the start parameters. A DSL datafeed
            // keeps its loaded config, because an update that races the start may have changed the indices after the master read them.
            List<String> sources = datafeedConfig.getEsqlQuery() != null ? task.getDatafeedIndices() : datafeedConfig.getIndices();
            if (sources == null) {
                return;
            }
            List<String> remoteIndices = RemoteClusterLicenseChecker.remoteIndices(sources);
            if (remoteIndices.isEmpty() == false) {
                throw ExceptionsHelper.badRequestException(
                    Messages.getMessage(
                        Messages.DATAFEED_NEEDS_REMOTE_CLUSTER_SEARCH,
                        datafeedConfig.getId(),
                        remoteIndices,
                        clusterService.getNodeName()
                    )
                );
            }
        }
    }

    private static DataDescription buildDataDescription(Job job) {
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        if (job.getDataDescription() != null) {
            dataDescription.setTimeField(job.getDataDescription().getTimeField());
        }
        dataDescription.setTimeFormat(DataDescription.EPOCH_MS);
        return dataDescription.build();
    }

}
