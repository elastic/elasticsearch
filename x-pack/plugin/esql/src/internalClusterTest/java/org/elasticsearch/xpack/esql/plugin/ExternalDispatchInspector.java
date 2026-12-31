/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;

/**
 * Test-only helper exposing package-private {@link DataNodeRequest} fields so multi-node ITs can
 * deterministically identify which worker hop received a specific seed split.
 */
public final class ExternalDispatchInspector {

    /**
     * Summary of an initial {@link DataNodeRequest} carrying external splits.
     */
    public record DispatchInfo(String sessionId, int splitCount, boolean containsSuffix) {}

    private ExternalDispatchInspector() {}

    @Nullable
    public static String sessionIdIfContainsSplitSuffix(TransportRequest request, String suffix) {
        DispatchInfo info = dispatchInfo(request, suffix);
        return info != null && info.containsSuffix() ? info.sessionId() : null;
    }

    @Nullable
    public static DispatchInfo dispatchInfo(TransportRequest request, String suffix) {
        if (request instanceof DataNodeRequest dnr) {
            int count = dnr.externalSplits().size();
            boolean contains = false;
            for (ExternalSplit split : dnr.externalSplits()) {
                if (split instanceof FileSplit file && file.path().objectName().endsWith(suffix)) {
                    contains = true;
                    break;
                }
            }
            return new DispatchInfo(dnr.sessionId(), count, contains);
        }
        return null;
    }
}
