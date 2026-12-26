/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;

import java.util.List;

public final class ClusterComputeTestUtils {
    private ClusterComputeTestUtils() {}

    public static void applyResponse(EsqlExecutionInfo executionInfo, String alias, @Nullable TimeValue took) {
        ClusterComputeHandler.updateExecutionInfo(
            executionInfo,
            alias,
            new ComputeResponse(DriverCompletionInfo.EMPTY, took, 1, 1, 0, 0, List.of()),
            true
        );
    }
}
