/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.multiproject.test;

import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;

import org.apache.lucene.tests.util.TimeUnits;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.FeatureFlag;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.cluster.util.resource.Resource;
import org.elasticsearch.test.rest.yaml.ClientYamlTestCandidate;
import org.elasticsearch.test.rest.yaml.ESClientYamlSuiteTestCase;
import org.junit.ClassRule;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Multi-project check of the x-pack YAML corpus. The corpus is split by top-level directory over a few subclasses, each
 * with its own cluster, so that Gradle runs them in parallel forks; {@link XpackWithMultipleProjectsClientYamlTestSuiteIT}
 * takes every directory the other subclasses do not, so no test is left out.
 */
// 100 minutes because the whole corpus outgrew 60 on a one-processor node, not because a case is slow.
@TimeoutSuite(millis = 100 * TimeUnits.MINUTE)
public abstract class AbstractXpackWithMultipleProjectsClientYamlTestSuiteIT extends MultipleProjectsClientYamlSuiteTestCase {

    /** Top-level directories run by {@link XpackWithMultipleProjectsEsqlClientYamlTestSuiteIT}. */
    static final Set<String> ESQL_DIRS = Set.of("esql");
    /** Top-level directories run by {@link XpackWithMultipleProjectsSecurityAndMlClientYamlTestSuiteIT}. */
    static final Set<String> SECURITY_AND_ML_DIRS = Set.of("ml", "security", "api_key");

    @ClassRule
    public static final ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .name("yamlRestTest")
        .setting("test.multi_project.enabled", "true")
        .setting("xpack.ml.enabled", "true")
        .setting("xpack.security.enabled", "true")
        .setting("xpack.watcher.enabled", "false")
        // Integration tests are supposed to enable/disable exporters before/after each test
        .setting("xpack.security.authc.token.enabled", "true")
        .setting("xpack.security.authc.api_key.enabled", "true")
        .setting("xpack.security.transport.ssl.enabled", "true")
        .setting("xpack.security.transport.ssl.key", "testnode.pem")
        .setting("xpack.security.transport.ssl.certificate", "testnode.crt")
        .setting("xpack.security.transport.ssl.verification_mode", "certificate")
        .setting("xpack.security.audit.enabled", "true")
        .setting("xpack.license.self_generated.type", "trial")
        // Federation is opt-in for users; this suite runs the ES|QL data source and dataset YAML tests, which are
        // skipped when their REST routes are unregistered. Known limitation: dropping this setting silently skips
        // those tests rather than failing them. Their capability gate cannot be tightened into a hard failure because
        // other runners of the same YAML files legitimately have federation off. Spelled out rather than taken from
        // Federation.FEDERATION_ENABLED because this source set does not have the ES|QL plugin on its classpath.
        .setting("esql.federation.enabled", "true")
        // disable ILM history, since it disturbs tests using _all
        .setting("indices.lifecycle.history_index_enabled", "false")
        .keystore("xpack.security.transport.ssl.secure_key_passphrase", "testnode")
        .configFile("testnode.pem", Resource.fromClasspath("/org/elasticsearch/xpack/security/transport/ssl/certs/simple/testnode.pem"))
        .configFile("testnode.crt", Resource.fromClasspath("/org/elasticsearch/xpack/security/transport/ssl/certs/simple/testnode.crt"))
        .configFile("service_tokens", Resource.fromClasspath("service_tokens"))
        .user(USER, PASS)
        // A user with index privileges only, see downsample-with-security/10_basic.yml
        .rolesFile(Resource.fromClasspath("roles.yml"))
        .user("downsample_limited_user", "limited-password", "downsample_limited_role", false)
        // A user that manages a source it cannot read, see downsample-with-security/10_basic.yml
        .user("downsample_unreadable_source_user", "unreadable-password", "downsample_unreadable_source_role", false)
        // A user with the same privileges on a data stream and on the targets, see downsample-with-security/10_basic.yml
        .user("downsample_data_stream_user", "data-stream-password", "downsample_data_stream_role", false)
        .feature(FeatureFlag.TIME_SERIES_MODE)
        .systemProperty("es.queryable_built_in_roles_enabled", () -> {
            final String enabled = System.getProperty("es.queryable_built_in_roles_enabled");
            return Objects.requireNonNullElse(enabled, "");
        })
        .build();

    protected AbstractXpackWithMultipleProjectsClientYamlTestSuiteIT(ClientYamlTestCandidate testCandidate) {
        super(testCandidate);
    }

    /**
     * The first segment of the candidate's path below the test root: {@code getApi()} is {@code security/authz} for a file in
     * {@code security/authz/}, and that file belongs with the {@code security} directory.
     */
    static String topLevelDir(ClientYamlTestCandidate candidate) {
        String api = candidate.getApi();
        int slash = api.indexOf('/');
        return slash < 0 ? api : api.substring(0, slash);
    }

    /** The candidates whose top-level directory {@code dirs} contains, or does not contain when {@code include} is false. */
    static List<Object[]> parameters(Set<String> dirs, boolean include) throws Exception {
        List<Object[]> selected = new ArrayList<>();
        for (Object[] candidate : ESClientYamlSuiteTestCase.createParameters()) {
            if (dirs.contains(topLevelDir((ClientYamlTestCandidate) candidate[0])) == include) {
                selected.add(candidate);
            }
        }
        return selected;
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }
}
