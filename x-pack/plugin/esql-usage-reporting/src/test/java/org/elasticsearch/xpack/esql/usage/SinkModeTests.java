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

    /** Removing any one of the six Usage API values (unset or blank) is a partial configuration: nothing, and the store is never asked. */
    public void testAPartialConfigurationNeverGoesToTheLocalStore() {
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
                assertThat(
                    key,
                    SinkMode.choose(partial, () -> { throw new AssertionError("a hosted node never asks for a local store"); }),
                    equalTo(SinkMode.NONE)
                );
            }
        }
    }

    /**
     * Any single Usage API setting is enough to make the node a hosted one with a broken injection, not a self-managed one: nothing,
     * and the store is never asked. Only the absence of all of them leaves the local store.
     */
    public void testAnyUsageApiSettingAloneKeepsTheNodeFromTheLocalStore() {
        Settings.Builder[] alone = new Settings.Builder[] {
            Settings.builder().put(UsageReportingSettings.URL.getKey(), "https://usage.example.com"),
            Settings.builder()
                .put(UsageReportingSettings.SSL_PREFIX + ".certificate", "client.crt")
                .put(UsageReportingSettings.SSL_PREFIX + ".key", "client.key"),
            Settings.builder().put(UsageReportingSettings.SSL_PREFIX + ".keystore.path", "client.p12"),
            Settings.builder().put(UsageReportingSettings.DEPLOYMENT_ID.getKey(), "d"),
            Settings.builder().put(UsageReportingSettings.CLUSTER_ID.getKey(), "c"),
            Settings.builder().put(UsageReportingSettings.PROVIDER.getKey(), "aws"),
            Settings.builder().put(UsageReportingSettings.REGION.getKey(), "eu-west-1"),
            // not a certificate, so it does not complete anything, but it is a Usage API setting all the same
            Settings.builder().put(UsageReportingSettings.SSL_PREFIX + ".verification_mode", "certificate"),
            // the pairs that the reviewers named: no Cloud id, but a provider and a region, or a url and its certificate
            Settings.builder().put(UsageReportingSettings.PROVIDER.getKey(), "aws").put(UsageReportingSettings.REGION.getKey(), "eu"),
            Settings.builder()
                .put(UsageReportingSettings.URL.getKey(), "https://usage.example.com")
                .put(UsageReportingSettings.SSL_PREFIX + ".certificate", "client.crt")
                .put(UsageReportingSettings.SSL_PREFIX + ".key", "client.key") };
        for (Settings.Builder builder : alone) {
            UsageReportingSettings partial = of(builder.put(UsageReportingSettings.ENABLED.getKey(), true));
            String label = builder.build().keySet().toString();
            assertThat(label, SinkMode.partlyConfigured(partial), is(true));
            assertThat(
                label,
                SinkMode.choose(partial, () -> { throw new AssertionError("a partial configuration never asks for a local store"); }),
                equalTo(SinkMode.NONE)
            );
        }
    }

    /** A blank value counts as unset, so a node whose settings are all blank is still a self-managed candidate. */
    public void testBlankUsageApiSettingsAreNotSet() {
        UsageReportingSettings blank = of(
            Settings.builder()
                .put(UsageReportingSettings.ENABLED.getKey(), true)
                .put(UsageReportingSettings.URL.getKey(), " ")
                .put(UsageReportingSettings.DEPLOYMENT_ID.getKey(), " ")
                .put(UsageReportingSettings.CLUSTER_ID.getKey(), "")
        );
        assertThat(SinkMode.partlyConfigured(blank), is(false));
        assertThat(SinkMode.choose(blank, () -> true), equalTo(SinkMode.LOCAL_STORE));
    }

    public void testAMissingClientCertificateIsAPartialConfiguration() {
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
