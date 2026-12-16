/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.ssl;

import org.elasticsearch.bootstrap.BootstrapCheck;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.AbstractBootstrapCheckTestCase;

public class TransportTLSBootstrapCheckTests extends AbstractBootstrapCheckTestCase {
    public void testTransportTlsSetting() {
        assertTrue(new TransportTLSBootstrapCheck().check(emptyContext).isFailure());
        assertTrue(
            new TransportTLSBootstrapCheck().check(
                createTestContext(Settings.builder().put("xpack.security.transport.ssl.enabled", false).build())
            ).isFailure()
        );
        assertTrue(
            new TransportTLSBootstrapCheck().check(
                createTestContext(Settings.builder().put("xpack.security.transport.ssl.enabled", true).build())
            ).isSuccess()
        );
    }

    public void testBootstrapCheckFailureMessage() {
        final Settings.Builder settings = Settings.builder();
        if (randomBoolean()) {
            // randomise between default-false & explicit-false
            settings.put("xpack.security.transport.ssl.enabled", false);
        }
        if (randomBoolean()) {
            // randomise between default-true & explicit-true
            settings.put("xpack.security.enabled", true);
        }

        final BootstrapCheck.BootstrapCheckResult result = new TransportTLSBootstrapCheck().check(createTestContext(settings.build()));
        assertTrue("Expected bootstrap failure", result.isFailure());
        assertEquals(
            "Transport SSL must be enabled if security is enabled. Please set "
                + "[xpack.security.transport.ssl.enabled] to [true] or disable security by setting "
                + "[xpack.security.enabled] to [false]",
            result.getMessage()
        );
    }

}
