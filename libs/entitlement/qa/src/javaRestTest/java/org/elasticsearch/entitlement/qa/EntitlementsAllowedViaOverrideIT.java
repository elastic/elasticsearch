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

import org.elasticsearch.core.Strings;
import org.junit.ClassRule;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.entitlement.qa.EntitlementsTestRule.ENTITLEMENT_QA_TEST_MODULE_NAME;
import static org.elasticsearch.entitlement.qa.EntitlementsTestRule.ENTITLEMENT_TEST_PLUGIN_NAME;

public class EntitlementsAllowedViaOverrideIT extends AbstractEntitlementsIT {

    private static Map<String, String> createPolicyOverrideSystemProperty(Path tempDir) {
        String policyOverride = Strings.format("""
            policy:
              %s:
                - load_native_libraries
                - files:
                    - path: %s
                      mode: read
            """, ENTITLEMENT_QA_TEST_MODULE_NAME, tempDir.resolve("read_dir"));
        var encodedPolicyOverride = Base64.getEncoder().encodeToString(policyOverride.getBytes(StandardCharsets.UTF_8));
        return Map.of("es.entitlements.policy." + ENTITLEMENT_TEST_PLUGIN_NAME, encodedPolicyOverride);
    }

    @ClassRule
    public static EntitlementsTestRule testRule = new EntitlementsTestRule(
        true,
        null,
        EntitlementsAllowedViaOverrideIT::createPolicyOverrideSystemProperty
    );

    public EntitlementsAllowedViaOverrideIT(@Name("className") String className, @Name("methodName") String methodName) {
        super(className, methodName, true);
    }

    @ParametersFactory
    public static Iterable<Object[]> data() {
        return parameters(Map.of("LoadNativeLibrariesCheckActions", Set.of("runtimeLoadLibrary"), "FileCheckActions", Set.of("fileList")));
    }

    @Override
    protected String getTestRestCluster() {
        return testRule.cluster.getHttpAddresses();
    }
}
