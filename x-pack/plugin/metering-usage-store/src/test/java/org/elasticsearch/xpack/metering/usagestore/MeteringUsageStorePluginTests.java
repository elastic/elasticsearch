/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.node.PluginComponentBinding;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.metering.usagestore.rest.RestGetUsageTotalsAction;
import org.elasticsearch.xpack.metering.usagestore.rest.RestStoreUsageAction;
import org.elasticsearch.xpack.metering.usagestore.storage.NoopUsageRecordStore;
import org.elasticsearch.xpack.metering.usagestore.storage.UsageRecordStore;
import org.elasticsearch.xpack.metering.usagestore.transport.GetUsageTotalsAction;

import java.util.Collection;
import java.util.List;

import static org.elasticsearch.xpack.metering.usagestore.MeteringUsageStorePlugin.METERING_USAGE_STORE_FEATURE_FLAG;
import static org.elasticsearch.xpack.metering.usagestore.MeteringUsageStorePlugin.USAGE_API_URL_SETTING;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MeteringUsageStorePluginTests extends ESTestCase {

    private static final String DISABLED_MESSAGE = "on-prem usage store is disabled, usage is reported to Usage API";

    public void testFollowsTheFeatureFlag() {
        assertThat(new MeteringUsageStorePlugin().enabled(), is(METERING_USAGE_STORE_FEATURE_FLAG.isEnabled()));
    }

    /** With the feature flag off, nothing of the plugin is reachable: no actions, REST handlers, system index, components or settings. */
    public void testRegistersNothingWithTheFeatureFlagOff() {
        MeteringUsageStorePlugin plugin = new MeteringUsageStorePlugin(false);
        assertThat(plugin.getActions(), empty());
        ActionPlugin.RestHandlersServices services = new ActionPlugin.RestHandlersServices(Settings.EMPTY, null, null, null);
        assertThat(plugin.getRestHandlers(services, () -> DiscoveryNodes.EMPTY_NODES, feature -> true), empty());
        assertThat(plugin.createComponents(mock(Plugin.PluginServices.class)), empty());
        assertThat(plugin.getSettings(), empty());
        assertThat(plugin.getSystemIndexDescriptors(Settings.EMPTY), empty());
    }

    public void testRegistersTheUsageApisWithTheFeatureFlagOn() {
        MeteringUsageStorePlugin plugin = new MeteringUsageStorePlugin(true);
        assertThat(
            plugin.getActions().stream().map(handler -> handler.getAction()).toList(),
            contains(sameInstance(StoreUsageAction.INSTANCE), sameInstance(GetUsageTotalsAction.INSTANCE))
        );
        ActionPlugin.RestHandlersServices services = new ActionPlugin.RestHandlersServices(Settings.EMPTY, null, null, null);
        assertThat(
            plugin.getRestHandlers(services, () -> DiscoveryNodes.EMPTY_NODES, feature -> true),
            contains(instanceOf(RestStoreUsageAction.class), instanceOf(RestGetUsageTotalsAction.class))
        );
        assertThat(
            plugin.getSystemIndexDescriptors(Settings.EMPTY).stream().map(SystemIndexDescriptor::getPrimaryIndex).toList(),
            contains(StoreUsageAction.USAGE_INDEX)
        );
    }

    /** The system index stays registered while the store is disabled, so the index remains protected either way. */
    public void testTheSystemIndexDoesNotDependOnTheStoreSwitch() {
        Settings settings = Settings.builder().put(USAGE_API_URL_SETTING, "https://usage-api.example.com").build();
        assertThat(
            new MeteringUsageStorePlugin(true).getSystemIndexDescriptors(settings)
                .stream()
                .map(SystemIndexDescriptor::getPrimaryIndex)
                .toList(),
            contains(StoreUsageAction.USAGE_INDEX)
        );
    }

    public void testTheStoreIsEnabledWithoutTheUsageApi() {
        try (MockLog mockLog = MockLog.capture(MeteringUsageStorePlugin.class)) {
            mockLog.addExpectation(new CountingExpectation(0));
            for (Settings settings : List.of(Settings.EMPTY, Settings.builder().put(USAGE_API_URL_SETTING, " ").build())) {
                assertThat(MeteringUsageStorePlugin.usageApiConfigured(settings), is(false));
                assertThat(store(settings), sameInstance(NoopUsageRecordStore.INSTANCE));
            }
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** Where the Usage API is configured, the store is disabled: decided and logged once at node start. */
    public void testTheStoreIsDisabledWithTheUsageApi() {
        Settings settings = Settings.builder().put(USAGE_API_URL_SETTING, "https://usage-api.example.com").build();
        assertThat(MeteringUsageStorePlugin.usageApiConfigured(settings), is(true));
        try (MockLog mockLog = MockLog.capture(MeteringUsageStorePlugin.class)) {
            mockLog.addExpectation(new CountingExpectation(1));
            assertThat(store(settings), sameInstance(NoopUsageRecordStore.INSTANCE));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** Starts the plugin as a node does and returns the store it binds for the actions. */
    private UsageRecordStore store(Settings settings) {
        Environment environment = TestEnvironment.newEnvironment(
            Settings.builder().put(settings).put(Environment.PATH_HOME_SETTING.getKey(), createTempDir()).build()
        );
        Plugin.PluginServices services = mock(Plugin.PluginServices.class);
        when(services.environment()).thenReturn(environment);
        Collection<?> components = new MeteringUsageStorePlugin(true).createComponents(services);
        assertThat(components.size(), equalTo(1));
        PluginComponentBinding<?, ?> binding = (PluginComponentBinding<?, ?>) components.iterator().next();
        assertThat(binding.inter(), equalTo(UsageRecordStore.class));
        return (UsageRecordStore) binding.impl();
    }

    /** Counts the INFO lines saying that the store is disabled. */
    private static class CountingExpectation implements MockLog.LoggingExpectation {
        private final int expected;
        private int count;

        CountingExpectation(int expected) {
            this.expected = expected;
        }

        @Override
        public void match(LogEvent event) {
            if (event.getLevel() == Level.INFO
                && event.getLoggerName().equals(MeteringUsageStorePlugin.class.getCanonicalName())
                && event.getMessage().getFormattedMessage().equals(DISABLED_MESSAGE)) {
                count++;
            }
        }

        @Override
        public void assertMatched() {
            assertThat("times the store was logged as disabled", count, equalTo(expected));
        }
    }
}
