/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.ExtensiblePlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.core.watcher.common.stats.Counters;
import org.elasticsearch.xpack.esql.action.EsqlPluginWithEnterpriseOrTrialLicense;
import org.elasticsearch.xpack.esql.spill.SpillSettings;
import org.elasticsearch.xpack.esql.spill.SpillStats;
import org.elasticsearch.xpack.esql.spill.disk.DiskSpillPlugin;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * A failed query is metered the same with spilling on. A compute then holds a lease on its spill scope, and what
 * releases the lease must not stand between the compute and its listener: a compute tells what its drivers did before
 * they failed only to a {@link ComputeCompletionListener}, and a listener wrapped to release the lease is not one.
 */
public class ExternalFailedQueryMeteringSpillIT extends ExternalFailedQueryMeteringIT {

    /**
     * Takes the metrics collectors, as the plugin of the tests above does, and the spill store providers, which the
     * loader finds in the disk module installed next to it.
     */
    public static final class EsqlEnterpriseWithCollectorAndSpill extends EsqlPluginWithEnterpriseOrTrialLicense {
        @Override
        public void loadExtensions(ExtensiblePlugin.ExtensionLoader loader) {
            loadMetricsCollectors(loader);
            loadSpillStoreProviders(loader);
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(EsqlQueryMetricsCollectorIT.EsqlEnterpriseWithCollector.class);
        plugins.add(EsqlEnterpriseWithCollectorAndSpill.class);
        plugins.add(DiskSpillPlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (SpillSettings.ESQL_SPILL_FEATURE_FLAG.isEnabled()) {
            // registered behind the flag only; a release build would refuse the setting before the test could skip
            settings.put(SpillSettings.ENABLED.getKey(), true);
        }
        return settings.build();
    }

    @Before
    public void requireSpill() {
        assumeTrue("the spill flag is on in snapshot builds", SpillSettings.ESQL_SPILL_FEATURE_FLAG.isEnabled());
    }

    /**
     * Every node the test started had a store: without one no compute gets a scope, and the tests would pass with
     * spilling silently off. And no compute kept its scope: the failed ones release their lease as the others do.
     */
    @After
    public void everyNodeHadAStoreAndNoScopeIsLeft() throws Exception {
        if (SpillSettings.ESQL_SPILL_FEATURE_FLAG.isEnabled() == false) {
            // the tests were skipped, and this runs all the same: the nodes have no store to ask about
            return;
        }
        for (SpillStats stats : internalCluster().getInstances(SpillStats.class)) {
            assertBusy(() -> {
                Counters counters = new Counters();
                stats.populate(counters);
                assertTrue("a node without a spill store", counters.hasCounters());
                assertThat("a compute left its scope open", counters.get(SpillStats.SCOPES), equalTo(0L));
            });
        }
    }
}
