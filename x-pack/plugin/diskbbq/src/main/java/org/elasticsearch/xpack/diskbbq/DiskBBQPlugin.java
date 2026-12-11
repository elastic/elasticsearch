/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.diskbbq;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.elasticsearch.Build;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfAutoCalibration;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfFlushConfigSource;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfMergeConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.QuantEncoding;
import org.elasticsearch.index.codec.vectors.diskbbq.es94.ES940DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es95.ES950DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.VectorsFormatProvider;
import org.elasticsearch.license.License;
import org.elasticsearch.license.LicenseUtils;
import org.elasticsearch.license.LicensedFeature;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.internal.InternalVectorFormatProviderPlugin;
import org.elasticsearch.xpack.core.XPackPlugin;

import java.util.concurrent.ExecutorService;

public class DiskBBQPlugin extends Plugin implements InternalVectorFormatProviderPlugin {

    public static final LicensedFeature.Momentary DISK_BBQ_FEATURE = LicensedFeature.momentary(
        "vector-search",
        "bbq_disk",
        License.OperationMode.ENTERPRISE
    );

    private final boolean statelessNode;

    public DiskBBQPlugin(Settings settings) {
        this.statelessNode = DiscoveryNode.isStateless(settings);
    }

    protected XPackLicenseState getLicenseState() {
        return XPackPlugin.getSharedLicenseState();
    }

    @Override
    public VectorsFormatProvider getVectorsFormatProvider() {
        return new VectorsFormatProvider() {
            @Override
            public boolean isVectorIndexTypeAllowed(IndexVersion indexVersionCreated, DenseVectorFieldMapper.VectorIndexType indexType) {
                return indexType != DenseVectorFieldMapper.VectorIndexType.BBQ_DISK
                    || indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_LICENSE_ENFORCEMENT) == false
                    || (statelessNode && DISK_BBQ_FEATURE.check(getLicenseState()));
            }

            @Override
            public KnnVectorsFormat getKnnVectorsFormat(
                IndexSettings indexSettings,
                DenseVectorFieldMapper.DenseVectorIndexOptions options,
                DenseVectorFieldMapper.VectorSimilarity similarity,
                DenseVectorFieldMapper.ElementType elementType,
                ExecutorService mergingExecutorService,
                int maxMergingWorkers,
                ExecutorService quantizerExecutorService,
                CircuitBreaker segmentBuildBreaker
            ) {
                if (options instanceof DenseVectorFieldMapper.BBQIVFIndexOptions diskbbq) {
                    if (indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.DISK_BBQ_LICENSE_ENFORCEMENT)
                        && DISK_BBQ_FEATURE.check(getLicenseState()) == false) {
                        throw LicenseUtils.newComplianceException(DISK_BBQ_FEATURE.getName());
                    }
                    int clusterSize = diskbbq.getClusterSize();
                    boolean onDiskRescore = diskbbq.isOnDiskRescore();
                    boolean onDiskMerge = diskbbq.isOnDiskMerge();
                    boolean doPrecondition = diskbbq.doPrecondition();
                    int flatIndexThreshold = diskbbq.getFlatIndexThreshold();
                    IndexVersion indexVersionCreated = indexSettings.getIndexVersionCreated();
                    // Lay vectors out per slice only on indices whose kNN queries search per slice; older slice indices
                    // restrict to a slice with a filter (see DenseVectorFieldType#createKnnQuery), even in ESNext segments.
                    final String sliceField = indexSettings.isSliceEnabled()
                        && indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_ES970_FORMAT) ? SliceIndexing.SLICE_KEY_FIELD_NAME : null;
                    boolean experimentalFeaturesEnabled = IndexSettings.DENSE_VECTOR_EXPERIMENTAL_FEATURES_SETTING.get(
                        indexSettings.getSettings()
                    );
                    if (Build.current().isSnapshot() && experimentalFeaturesEnabled) {
                        if (diskbbq.usesAshFormat()) {
                            return new ESNextDiskASHVectorsFormat(
                                diskbbq.ashConfigResolver(),
                                clusterSize,
                                ESNextDiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                                elementType,
                                onDiskRescore,
                                mergingExecutorService,
                                maxMergingWorkers,
                                quantizerExecutorService,
                                flatIndexThreshold,
                                sliceField,
                                IvfFlushConfigSource.empty(),
                                IvfMergeConfigResolver.useCodecDefault(),
                                onDiskMerge,
                                segmentBuildBreaker
                            );
                        }
                        IvfMergeConfigResolver nextMergeConfigResolver = diskbbq.autoCalibrate()
                            ? IvfAutoCalibration.mergeConfigResolver(clusterSize, diskbbq.autoCalibrationProfile())
                            : IvfMergeConfigResolver.useCodecDefault();
                        return new ESNextDiskBBQVectorsFormat(
                            QuantEncoding.fromBits((byte) diskbbq.resolve(null).bits()),
                            clusterSize,
                            ESNextDiskBBQVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                            elementType,
                            onDiskRescore,
                            mergingExecutorService,
                            maxMergingWorkers,
                            doPrecondition,
                            ESNextDiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                            flatIndexThreshold,
                            sliceField,
                            IvfFlushConfigSource.empty(),
                            nextMergeConfigResolver,
                            onDiskMerge
                        );
                    } else if (indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_ES970_FORMAT)) {
                        if (diskbbq.usesAshFormat()) {
                            return new ES970DiskASHVectorsFormat(
                                diskbbq.ashConfigResolver(),
                                clusterSize,
                                ES970DiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                                elementType,
                                onDiskRescore,
                                mergingExecutorService,
                                maxMergingWorkers,
                                quantizerExecutorService,
                                flatIndexThreshold,
                                sliceField,
                                IvfFlushConfigSource.empty(),
                                IvfMergeConfigResolver.useCodecDefault(),
                                onDiskMerge,
                                segmentBuildBreaker
                            );
                        }
                        IvfMergeConfigResolver mergeConfigResolver = diskbbq.autoCalibrate()
                            ? IvfAutoCalibration.mergeConfigResolver(clusterSize, diskbbq.autoCalibrationProfile())
                            : IvfMergeConfigResolver.useCodecDefault();
                        return new ES970DiskBBQVectorsFormat(
                            QuantEncoding.fromBits((byte) diskbbq.resolve(null).bits()),
                            clusterSize,
                            ES970DiskBBQVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                            elementType,
                            onDiskRescore,
                            mergingExecutorService,
                            maxMergingWorkers,
                            doPrecondition,
                            ES970DiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                            flatIndexThreshold,
                            sliceField,
                            IvfFlushConfigSource.empty(),
                            mergeConfigResolver,
                            onDiskMerge
                        );
                    } else if (indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_ES950_AUTO_CALIBRATE)) {
                        IvfMergeConfigResolver mergeConfigResolver = diskbbq.autoCalibrate()
                            ? IvfAutoCalibration.mergeConfigResolver(clusterSize, diskbbq.autoCalibrationProfile())
                            : IvfMergeConfigResolver.useCodecDefault();
                        return new ES950DiskBBQVectorsFormat(
                            QuantEncoding.fromBits((byte) diskbbq.resolve(null).bits()),
                            clusterSize,
                            ES950DiskBBQVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                            elementType,
                            onDiskRescore,
                            mergingExecutorService,
                            maxMergingWorkers,
                            doPrecondition,
                            ES950DiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                            flatIndexThreshold,
                            IvfFlushConfigSource.empty(),
                            mergeConfigResolver,
                            onDiskMerge
                        );
                    }
                    return new ES940DiskBBQVectorsFormat(
                        ES940DiskBBQVectorsFormat.QuantEncoding.fromBits((byte) diskbbq.resolve(null).bits()),
                        clusterSize,
                        ES940DiskBBQVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                        elementType,
                        onDiskRescore,
                        mergingExecutorService,
                        maxMergingWorkers,
                        doPrecondition,
                        ES940DiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                        flatIndexThreshold,
                        ES940DiskBBQVectorsFormat.VERSION_CURRENT,
                        onDiskMerge
                    );
                }
                return null;
            }
        };
    }

}
