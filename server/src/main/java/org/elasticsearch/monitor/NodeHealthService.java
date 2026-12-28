/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.monitor;

import java.util.List;

@FunctionalInterface
public interface NodeHealthService {

    StatusInfo getHealth();

    /**
     * Returns a service that is unhealthy if any of {@code services} is, reporting all their unhealthy statuses, or otherwise reports the
     * first service's status.
     */
    static NodeHealthService combine(List<NodeHealthService> services) {
        if (services.size() == 1) {
            return services.getFirst();
        }
        return () -> {
            StatusInfo first = null;
            StringBuilder unhealthy = null;
            for (NodeHealthService service : services) {
                final StatusInfo statusInfo = service.getHealth();
                if (first == null) {
                    first = statusInfo;
                }
                if (statusInfo.getStatus() == StatusInfo.Status.UNHEALTHY) {
                    if (unhealthy == null) {
                        unhealthy = new StringBuilder(statusInfo.getInfo());
                    } else {
                        unhealthy.append("; ").append(statusInfo.getInfo());
                    }
                }
            }
            return unhealthy == null ? first : new StatusInfo(StatusInfo.Status.UNHEALTHY, unhealthy.toString());
        };
    }
}
