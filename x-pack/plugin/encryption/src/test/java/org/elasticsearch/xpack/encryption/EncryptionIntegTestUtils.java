/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.encryption;

import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.common.settings.ClusterSecrets;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.SecureClusterStateSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Strings;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** Helpers shared by the encryption tests here and in the stateless module. */
public final class EncryptionIntegTestUtils {

    private EncryptionIntegTestUtils() {}

    /** Secure settings with {@code passwordId} as the active password id and {@code password} as its password. */
    public static Settings passwordSettings(String passwordId, String password) {
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, passwordId);
        secure.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + passwordId, password);
        return Settings.builder().setSecureSettings(secure).build();
    }

    /** File settings whose cluster secrets hold the given secrets, as alternating names and values. */
    public static String clusterSecretsJson(long version, String... namesAndValues) {
        return Strings.format("""
            {
                "metadata": {
                    "version": "%s",
                    "compatibility": "8.4.0"
                },
                "state": {
                    "cluster_secrets": {
                        "string_secrets": {%s}
                    }
                }
            }""", version, stringSecrets(namesAndValues));
    }

    /** {@code state} with cluster secrets that hold the given secrets, as alternating names and values. */
    static ClusterState withClusterSecrets(ClusterState state, String... namesAndValues) throws IOException {
        String json = "{\"string_secrets\":{" + stringSecrets(namesAndValues) + "}}";
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
            return ClusterState.builder(state)
                .putCustom(ClusterSecrets.TYPE, new ClusterSecrets(1, SecureClusterStateSettings.fromXContent(parser)))
                .build();
        }
    }

    private static String stringSecrets(String... namesAndValues) {
        StringBuilder secrets = new StringBuilder();
        for (int i = 0; i < namesAndValues.length; i += 2) {
            secrets.append(i == 0 ? "" : ",")
                .append('"')
                .append(namesAndValues[i])
                .append("\":\"")
                .append(namesAndValues[i + 1])
                .append('"');
        }
        return secrets.toString();
    }

    /** The joining node logs the reason it can't join, whether it rejected the join validation itself or the master rejected the join. */
    public static final class JoinRejectedExpectation implements MockLog.LoggingExpectation {
        private final CountDownLatch seen = new CountDownLatch(1);

        @Override
        public void match(LogEvent event) {
            for (Throwable t = event.getThrown(); t != null; t = t.getCause()) {
                if (t.getMessage() != null
                    && t.getMessage().contains("cannot join the cluster: the cluster uses a cluster state encryption key")) {
                    seen.countDown();
                }
            }
        }

        @Override
        public void assertMatched() {
            assertEquals("expected the join to be rejected", 0, seen.getCount());
        }

        @Override
        public void awaitMatched(long millis) throws InterruptedException {
            assertTrue("expected the join to be rejected", seen.await(millis, TimeUnit.MILLISECONDS));
        }
    }
}
