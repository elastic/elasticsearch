/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.type.SupportedVersion;

public class SupportedVersionTests extends ESTestCase {
    private static final TransportVersion CREATED = TransportVersion.current();
    private static final TransportVersion BELOW = TransportVersionUtils.getPreviousVersion(CREATED);

    /** Where the flag is on, the type is supported from the version it was created on, in a release build as in a snapshot build. */
    public void testUnderFeatureFlagIsSupportedFromTheCreatedVersionWhereTheFlagIsOn() {
        SupportedVersion supported = SupportedVersion.underFeatureFlag(() -> flag(true), CREATED);
        for (boolean snapshot : new boolean[] { true, false }) {
            assertTrue(supported.supportedOn(CREATED, snapshot));
            assertFalse(supported.supportedOn(BELOW, snapshot));
        }
        assertTrue(supported.underConstruction());
    }

    public void testUnderFeatureFlagIsNotSupportedWhereTheFlagIsOff() {
        SupportedVersion supported = SupportedVersion.underFeatureFlag(() -> flag(false), CREATED);
        for (boolean snapshot : new boolean[] { true, false }) {
            assertFalse(supported.supportedOn(CREATED, snapshot));
            assertFalse(supported.supportedOn(BELOW, snapshot));
        }
        assertTrue(supported.underConstruction());
    }

    public void testUnderFeatureFlagReadsTheFlagOnlyWhenSupportIsChecked() {
        SupportedVersion supported = SupportedVersion.underFeatureFlag(() -> { throw new AssertionError("read too early"); }, CREATED);
        assertTrue(supported.underConstruction());
    }

    /**
     * A flag whose state the test sets. {@link FeatureFlag} takes its state from the build and a system property, which a test
     * cannot set for both states.
     */
    private static FeatureFlag flag(boolean enabled) {
        return new FeatureFlag("esql_supported_version_test") {
            @Override
            public boolean isEnabled() {
                return enabled;
            }
        };
    }
}
