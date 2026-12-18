/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.deprecation;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.core.UpdateForV10;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.deprecation.DeprecationIssue;
import org.elasticsearch.xpack.core.transform.TransformDeprecations;
import org.elasticsearch.xpack.core.transform.transforms.TransformConfig;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Cluster-specific deprecation checks, this is used to populate the {@code cluster_settings} field
 */
public class ClusterDeprecationChecker {

    private static final Logger logger = LogManager.getLogger(ClusterDeprecationChecker.class);
    private final NamedXContentRegistry xContentRegistry;
    private final boolean securityEnabled;

    ClusterDeprecationChecker(NamedXContentRegistry xContentRegistry, boolean securityEnabled) {
        this.xContentRegistry = xContentRegistry;
        this.securityEnabled = securityEnabled;
    }

    public List<DeprecationIssue> check(List<TransformConfig> transformConfigs) {
        List<DeprecationIssue> allIssues = new ArrayList<>();
        checkTransformSettings(transformConfigs, allIssues);
        if (securityEnabled) {
            checkTransformCredentials(transformConfigs, allIssues);
        }
        return allIssues;
    }

    private void checkTransformSettings(List<TransformConfig> transformConfigs, List<DeprecationIssue> allIssues) {
        for (var config : transformConfigs) {
            try {
                allIssues.addAll(config.checkForDeprecations(xContentRegistry));
            } catch (IOException e) {
                logger.warn("failed to check transformation settings for '" + config.getId() + "'", e);
            }
        }
    }

    @UpdateForV10(owner = UpdateForV10.Owner.MACHINE_LEARNING) // transforms missing credentials fail in 10.0, remove this check
    private static void checkTransformCredentials(List<TransformConfig> transformConfigs, List<DeprecationIssue> allIssues) {
        for (var config : transformConfigs) {
            if (config.hasStoredCredentials() == false) {
                allIssues.add(
                    new DeprecationIssue(
                        DeprecationIssue.Level.WARNING,
                        "Transform [" + config.getId() + "] has no stored user credentials",
                        TransformDeprecations.UPDATE_TRANSFORM_URL,
                        TransformDeprecations.ACTION_STORE_TRANSFORM_CREDENTIALS,
                        false,
                        null
                    )
                );
            }
        }
    }
}
