/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

/** The sink rule is a pure function of the settings and of whether a local store exists, so its whole matrix runs without a node. */
public class SinkModeTests extends ESTestCase {

    private static final String[] IDENTITY_KEYS = {
        UsageReportingSettings.DEPLOYMENT_ID.getKey(),
        UsageReportingSettings.CLUSTER_ID.getKey(),
        UsageReportingSettings.PROVIDER.getKey(),
        UsageReportingSettings.REGION.getKey() };

    private static Settings.Builder complete() {
        return Settings.builder()
            .put(UsageReportingSettings.ENABLED.getKey(), true)
            .put(UsageReportingSettings.URL.getKey(), "https://usage.example.com")
            .put(UsageReportingSettings.DEPLOYMENT_ID.getKey(), "d")
            .put(UsageReportingSettings.CLUSTER_ID.getKey(), "c")
            .put(UsageReportingSettings.PROVIDER.getKey(), "aws")
            .put(UsageReportingSettings.REGION.getKey(), "eu-west-1")
            .put(UsageReportingSettings.SSL_PREFIX + ".certificate", "client.crt")
            .put(UsageReportingSettings.SSL_PREFIX + ".key", "client.key");
    }

    private static UsageReportingSettings of(Settings.Builder builder) {
        return UsageReportingSettings.of(builder.build());
    }

    public void testACompleteConfigurationIsTheUsageApiAndNeverLooksForAStore() {
        AtomicInteger asked = new AtomicInteger();
        assertThat(SinkMode.choose(of(complete()), () -> {
            asked.incrementAndGet();
            return true;
        }), equalTo(SinkMode.USAGE_API));
        assertThat(asked.get(), equalTo(0));
        assertThat(SinkMode.partlyConfigured(of(complete())), is(false));
    }

    public void testNothingConfiguredIsTheLocalStoreIfThereIsOne() {
        UsageReportingSettings none = of(Settings.builder().put(UsageReportingSettings.ENABLED.getKey(), true));
        assertThat(SinkMode.choose(none, () -> true), equalTo(SinkMode.LOCAL_STORE));
        assertThat(SinkMode.choose(none, () -> false), equalTo(SinkMode.NONE));
        assertThat(SinkMode.partlyConfigured(none), is(false));
    }

    /**
     * Removing any one of the six Usage API values (unset or blank) is a partial configuration, and as long as a deployment id or a
     * cluster id remains (the other one always does) the node looks hosted: nothing, and the store is never asked.
     */
    public void testAPartialConfigurationOfAHostedNodeNeverGoesToTheLocalStore() {
        String[] keys = new String[IDENTITY_KEYS.length + 1];
        System.arraycopy(IDENTITY_KEYS, 0, keys, 0, IDENTITY_KEYS.length);
        keys[IDENTITY_KEYS.length] = UsageReportingSettings.URL.getKey();
        for (String key : keys) {
            for (boolean blank : new boolean[] { false, true }) {
                Settings.Builder builder = complete();
                if (blank) {
                    builder.put(key, " ");
                } else {
                    builder.putNull(key);
                }
                UsageReportingSettings partial = of(builder);
                assertThat(key, SinkMode.partlyConfigured(partial), is(true));
                assertThat(key, SinkMode.looksHosted(partial), is(true));
                assertThat(
                    key,
                    SinkMode.choose(partial, () -> { throw new AssertionError("a hosted node never asks for a local store"); }),
                    equalTo(SinkMode.NONE)
                );
            }
        }
    }

    /** Without a deployment id or a cluster id, whatever else is set is not a Cloud marker: the local store rule applies. */
    public void testAPartialConfigurationWithoutCloudIdsFollowsTheLocalStoreRule() {
        for (String key : new String[] {
            UsageReportingSettings.PROVIDER.getKey(),
            UsageReportingSettings.REGION.getKey(),
            UsageReportingSettings.URL.getKey() }) {
            Settings.Builder builder = Settings.builder()
                .put(UsageReportingSettings.ENABLED.getKey(), true)
                .put(key, key.endsWith("url") ? "https://usage.example.com" : "x");
            UsageReportingSettings partial = of(builder);
            assertThat(key, SinkMode.partlyConfigured(partial), is(true));
            assertThat(key, SinkMode.looksHosted(partial), is(false));
            assertThat(key, SinkMode.choose(partial, () -> true), equalTo(SinkMode.LOCAL_STORE));
            assertThat(key, SinkMode.choose(partial, () -> false), equalTo(SinkMode.NONE));
        }
    }

    public void testAMissingClientCertificateIsAPartialConfigurationOfAHostedNode() {
        for (Consumer<Settings.Builder> remove : List.<Consumer<Settings.Builder>>of(
            b -> b.putNull(UsageReportingSettings.SSL_PREFIX + ".certificate"),
            b -> b.putNull(UsageReportingSettings.SSL_PREFIX + ".key")
        )) {
            Settings.Builder builder = complete();
            remove.accept(builder);
            UsageReportingSettings partial = of(builder);
            assertThat(SinkMode.partlyConfigured(partial), is(true));
            assertThat(SinkMode.choose(partial, () -> true), equalTo(SinkMode.NONE));
        }
    }

    /** A keystore is the other way to give the client certificate. */
    public void testAKeystoreIsAClientCertificate() {
        Settings.Builder builder = complete().putNull(UsageReportingSettings.SSL_PREFIX + ".certificate")
            .putNull(UsageReportingSettings.SSL_PREFIX + ".key")
            .put(UsageReportingSettings.SSL_PREFIX + ".keystore.path", "client.p12");
        assertThat(SinkMode.choose(of(builder), () -> true), equalTo(SinkMode.USAGE_API));
    }

    /** The boundary of the guard from the other side: a lone deployment id or cluster id is enough to look hosted. */
    public void testALoneCloudIdIsEnoughToLookHosted() {
        for (String key : new String[] { UsageReportingSettings.DEPLOYMENT_ID.getKey(), UsageReportingSettings.CLUSTER_ID.getKey() }) {
            UsageReportingSettings settings = of(Settings.builder().put(UsageReportingSettings.ENABLED.getKey(), true).put(key, "x"));
            assertThat(key, SinkMode.looksHosted(settings), is(true));
            assertThat(
                key,
                SinkMode.choose(settings, () -> { throw new AssertionError("a hosted node never asks for a local store"); }),
                equalTo(SinkMode.NONE)
            );
        }
        assertThat(SinkMode.looksHosted(of(Settings.builder().put(UsageReportingSettings.DEPLOYMENT_ID.getKey(), " "))), is(false));
    }

    public void testAnUnusableUrlIsAPartialConfiguration() {
        UsageReportingSettings settings = of(complete().put(UsageReportingSettings.URL.getKey(), "ftp://usage.example.com"));
        assertThat(SinkMode.partlyConfigured(settings), is(true));
        assertThat(SinkMode.choose(settings, () -> false), equalTo(SinkMode.NONE));
    }

    public void testOnlyACertificateIsAPartialConfiguration() {
        UsageReportingSettings settings = of(
            Settings.builder()
                .put(UsageReportingSettings.ENABLED.getKey(), true)
                .put(UsageReportingSettings.SSL_PREFIX + ".keystore.path", "client.p12")
        );
        assertThat(SinkMode.partlyConfigured(settings), is(true));
    }

    public void testLabels() {
        assertThat(SinkMode.USAGE_API.label(), equalTo("usage_api"));
        assertThat(SinkMode.LOCAL_STORE.label(), equalTo("local_store"));
        assertThat(SinkMode.NONE.label(), equalTo("none"));
    }
}
