/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.test.rest;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.FeatureFlag;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.cluster.util.resource.Resource;
import org.elasticsearch.test.rest.yaml.ClientYamlTestCandidate;
import org.junit.Before;
import org.junit.ClassRule;

import java.util.Objects;

public class XPackRestIT extends AbstractXPackRestTest {

    @ClassRule
    public static final ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .name("yamlRestTest")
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
        .keystore("bootstrap.password", "x-pack-test-password")
        .keystore("xpack.security.transport.ssl.secure_key_passphrase", "testnode")
        .setting("xpack.searchable.snapshot.shared_cache.size", "16MB")
        .setting("xpack.searchable.snapshot.shared_cache.region_size", "256KB")
        .user("x_pack_rest_user", "x-pack-test-password")
        .feature(FeatureFlag.TIME_SERIES_MODE)
        // _test connectivity probe is FeatureFlag-gated (release-off); enable so 210_data_source.yml cases run.
        .feature(FeatureFlag.ESQL_DATA_SOURCE_TEST_CONNECTION)
        // ASH is gated by a feature flag (release-off); enable so 46_knn_search_bbq_ivf_ash.yml runs in release builds.
        .feature(FeatureFlag.ASH_QUANTIZATION)
        // ES|QL nested is gated by a feature flag (release-off); enable so the nested esql yaml tests run in release builds.
        .feature(FeatureFlag.ESQL_NESTED)
        .configFile("testnode.pem", Resource.fromClasspath("org/elasticsearch/xpack/security/transport/ssl/certs/simple/testnode.pem"))
        .configFile("testnode.crt", Resource.fromClasspath("org/elasticsearch/xpack/security/transport/ssl/certs/simple/testnode.crt"))
        .configFile("service_tokens", Resource.fromClasspath("service_tokens"))
        .systemProperty("es.queryable_built_in_roles_enabled", () -> {
            final String enabled = System.getProperty("es.queryable_built_in_roles_enabled");
            return Objects.requireNonNullElse(enabled, "");
        })
        .build();

    public XPackRestIT(@Name("yaml") ClientYamlTestCandidate testCandidate) {
        super(testCandidate);
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() throws Exception {
        return createParameters();
    }

    /**
     * Some rest tests depend on the trial license being generated before they run
     */
    @Before
    public void setupLicense() {
        super.waitForLicense();
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }
}
