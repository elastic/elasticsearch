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

import org.junit.ClassRule;

import java.util.List;

/**
 * Tests the system property actions with only the entitlement to write all system properties.
 * Every write must work, with no property listed, both through {@link System#setProperty(String, String)}
 * and through the object from {@link System#getProperties()}.
 */
public class EntitlementsWriteAllSystemPropertiesIT extends AbstractEntitlementsIT {

    @ClassRule
    public static EntitlementsTestRule testRule = new EntitlementsTestRule(
        true,
        (builder, tempDir) -> builder.value("write_all_system_properties")
    );

    public EntitlementsWriteAllSystemPropertiesIT(@Name("actionName") String actionName, @Name("expectAllowed") boolean expectAllowed) {
        super(actionName, expectAllowed);
    }

    @ParametersFactory
    public static Iterable<Object[]> data() {
        return List.of(
            new Object[] { "setSystemProperty", true },
            new Object[] { "clearSystemProperty", true },
            new Object[] { "setUnlistedSystemProperty", true },
            new Object[] { "writeThroughSystemProperties", true },
            new Object[] { "writeThroughSystemPropertiesCollections", true }
        );
    }

    @Override
    protected String getTestRestCluster() {
        return testRule.cluster.getHttpAddresses();
    }
}
