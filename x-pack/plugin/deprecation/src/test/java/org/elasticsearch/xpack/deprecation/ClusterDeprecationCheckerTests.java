/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.deprecation;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.deprecation.DeprecationIssue;
import org.elasticsearch.xpack.core.transform.TransformDeprecations;
import org.elasticsearch.xpack.core.transform.transforms.DestConfig;
import org.elasticsearch.xpack.core.transform.transforms.SourceConfig;
import org.elasticsearch.xpack.core.transform.transforms.TransformConfig;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

public class ClusterDeprecationCheckerTests extends ESTestCase {

    public void testTransformsWithoutStoredCredentials() {
        var checker = new ClusterDeprecationChecker(NamedXContentRegistry.EMPTY, true);

        var issues = missingCredentialsIssues(
            checker,
            List.of(
                transform("no-headers", null, null),
                transform("trace-header-only", Map.of("x-trace-id", "abc"), null),
                transform("auth-header", Map.of("_xpack_security_authentication", "auth"), null),
                transform("credential-id", null, "cred-1")
            )
        );

        assertThat(issues, equalTo(List.of(missingCredentialsIssue("no-headers"), missingCredentialsIssue("trace-header-only"))));
    }

    public void testSecurityDisabledReportsNoMissingCredentials() {
        var checker = new ClusterDeprecationChecker(NamedXContentRegistry.EMPTY, false);

        assertThat(missingCredentialsIssues(checker, List.of(transform("no-headers", null, null))), empty());
    }

    private static List<DeprecationIssue> missingCredentialsIssues(ClusterDeprecationChecker checker, List<TransformConfig> configs) {
        return checker.check(configs)
            .stream()
            .filter(issue -> issue.getDetails().equals(TransformDeprecations.ACTION_STORE_TRANSFORM_CREDENTIALS))
            .toList();
    }

    private static TransformConfig transform(String id, Map<String, String> headers, String credentialId) {
        return TransformConfig.builder()
            .setId(id)
            .setSource(new SourceConfig(randomAlphaOfLength(10)))
            .setDest(new DestConfig(randomAlphaOfLength(10), List.of(), null))
            .setHeaders(headers)
            .setCredentialId(credentialId)
            .build();
    }

    private static DeprecationIssue missingCredentialsIssue(String transformId) {
        return new DeprecationIssue(
            DeprecationIssue.Level.WARNING,
            "Transform [" + transformId + "] has no stored user credentials",
            TransformDeprecations.UPDATE_TRANSFORM_URL,
            TransformDeprecations.ACTION_STORE_TRANSFORM_CREDENTIALS,
            false,
            null
        );
    }
}
