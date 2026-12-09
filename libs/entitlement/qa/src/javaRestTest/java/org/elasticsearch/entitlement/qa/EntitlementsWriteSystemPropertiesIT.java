/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement.qa;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.entitlement.qa.test.EntitlementTest.ExpectedAccess;
import org.junit.ClassRule;

import java.util.List;
import java.util.Map;

/**
 * Tests the system property actions that need the entitlement to write all system properties,
 * with only the entitlement that lists the properties that may be written.
 * Every one of these writes must be ignored, including a write to a listed property
 * through the object from {@link System#getProperties()}.
 */
public class EntitlementsWriteSystemPropertiesIT extends AbstractEntitlementsIT {

    @ClassRule
    public static EntitlementsTestRule testRule = new EntitlementsTestRule(
        true,
        (builder, tempDir) -> builder.value(
            Map.of("write_system_properties", Map.of("properties", List.of("es.entitlements.checkWriteThroughSystemProperties")))
        )
    );

    public EntitlementsWriteSystemPropertiesIT(@Name("className") String className, @Name("methodName") String methodName) {
        super(className, methodName, false);
    }

    @ParametersFactory
    public static Iterable<Object[]> data() {
        return parameters(
            action -> action.className().equals("SystemPropertiesActions") && action.expectedAccess() == ExpectedAccess.ES_MODULES_ONLY
        );
    }

    @Override
    protected String getTestRestCluster() {
        return testRule.cluster.getHttpAddresses();
    }
}
