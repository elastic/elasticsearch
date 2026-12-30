/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.ingest.attachment;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;

import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class AttachmentMemoryReservationTests extends ESTestCase {

    private static CircuitBreaker requestBreaker(long limitBytes) {
        Settings settings = Settings.builder()
            .put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false)
            .put(HierarchyCircuitBreakerService.TOTAL_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), "100%")
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), limitBytes + "b")
            .build();
        return new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            settings,
            List.of(),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        ).getBreaker(CircuitBreaker.REQUEST);
    }

    public void testChargeReleaseAndClose() {
        CircuitBreaker breaker = requestBreaker(1000);
        AttachmentMemoryReservation reservation = new AttachmentMemoryReservation(breaker, "data");
        reservation.charge(300);
        reservation.charge(400);
        reservation.release(500);
        assertThat(reservation.reserved(), equalTo(200L));
        assertThat(breaker.getUsed(), equalTo(200L));
        // never gives back more than it reserved
        reservation.release(1000);
        assertThat(breaker.getUsed(), equalTo(0L));
        reservation.charge(100);
        reservation.close();
        reservation.close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testTripReservesNothing() {
        CircuitBreaker breaker = requestBreaker(1000);
        try (AttachmentMemoryReservation reservation = new AttachmentMemoryReservation(breaker, "data")) {
            reservation.charge(600);
            CircuitBreakingException e = expectThrows(CircuitBreakingException.class, () -> reservation.charge(600));
            assertThat(e.getMessage(), containsString("[request] Data too large"));
            assertThat(e.getMessage(), containsString("ingest_attachment[data]"));
            assertThat(e.getByteLimit(), equalTo(1000L));
            assertThat(reservation.reserved(), equalTo(600L));
            assertThat(breaker.getUsed(), equalTo(600L));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }
}
