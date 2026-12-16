/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.monitor;

import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

public class NodeHealthServiceTests extends ESTestCase {

    public void testCombineIsUnhealthyIfAnyServiceIs() {
        StatusInfo healthy = new StatusInfo(StatusInfo.Status.HEALTHY, "healthy");
        AtomicReference<StatusInfo> firstStatus = new AtomicReference<>(healthy);
        AtomicReference<StatusInfo> secondStatus = new AtomicReference<>(new StatusInfo(StatusInfo.Status.HEALTHY, "also healthy"));
        NodeHealthService first = firstStatus::get;

        assertSame(first, NodeHealthService.combine(List.of(first)));

        NodeHealthService combined = NodeHealthService.combine(List.of(first, secondStatus::get));
        assertSame(healthy, combined.getHealth());

        secondStatus.set(new StatusInfo(StatusInfo.Status.UNHEALTHY, "second unhealthy"));
        assertEquals(new StatusInfo(StatusInfo.Status.UNHEALTHY, "second unhealthy"), combined.getHealth());

        firstStatus.set(new StatusInfo(StatusInfo.Status.UNHEALTHY, "first unhealthy"));
        assertEquals(new StatusInfo(StatusInfo.Status.UNHEALTHY, "first unhealthy; second unhealthy"), combined.getHealth());
    }
}
