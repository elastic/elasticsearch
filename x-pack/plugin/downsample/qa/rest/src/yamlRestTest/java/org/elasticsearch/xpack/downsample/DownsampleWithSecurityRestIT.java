/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.downsample;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.util.resource.Resource;
import org.elasticsearch.test.rest.yaml.ClientYamlTestCandidate;
import org.elasticsearch.test.rest.yaml.ESClientYamlSuiteTestCase;
import org.junit.ClassRule;

public class DownsampleWithSecurityRestIT extends ESClientYamlSuiteTestCase {

    public static final String USERNAME = "elastic_admin";
    public static final String PASSWORD = "admin-password";

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .module("x-pack-downsample")
        .module("x-pack-analytics")     // for histogram
        .setting("xpack.license.self_generated.type", "trial")
        .setting("xpack.security.enabled", "true")
        .rolesFile(Resource.fromClasspath("roles.yml"))
        .user(USERNAME, PASSWORD)
        // A user with index privileges only, see downsample-with-security/10_basic.yml
        .user("downsample_limited_user", "limited-password", "downsample_limited_role", false)
        // A user that manages a source it cannot read, see downsample-with-security/10_basic.yml
        .user("downsample_unreadable_source_user", "unreadable-password", "downsample_unreadable_source_role", false)
        // The same, but also allowed to create the targets that match a pattern, see downsample-with-security/10_basic.yml
        .user("downsample_target_creator_user", "creator-password", "downsample_target_creator_role", false)
        // A user with the same privileges on a data stream and on the targets, see downsample-with-security/10_basic.yml
        .user("downsample_data_stream_user", "data-stream-password", "downsample_data_stream_role", false)
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    public DownsampleWithSecurityRestIT(@Name("yaml") final ClientYamlTestCandidate testCandidate) {
        super(testCandidate);
    }

    @Override
    protected Settings restClientSettings() {
        String authentication = basicAuthHeaderValue(USERNAME, new SecureString(PASSWORD.toCharArray()));
        return Settings.builder().put(super.restClientSettings()).put(ThreadContext.PREFIX + ".Authorization", authentication).build();
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() throws Exception {
        return ESClientYamlSuiteTestCase.createParameters("downsample-with-security");
    }
}
