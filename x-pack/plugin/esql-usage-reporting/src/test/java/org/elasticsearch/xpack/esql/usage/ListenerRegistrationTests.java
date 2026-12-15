/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.plugins.MockPluginsService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.instanceOf;

/**
 * The link that no other test exercises: ES|QL creates the listener of this plugin from the service registration in
 * {@code META-INF/services/org.elasticsearch.xpack.core.esql.QueryMetricsListener}, through the same extension code of the plugins
 * service that {@code EsqlPlugin#loadMetricsCollectors} uses. If the file or the constructor were wrong, nothing would be reported
 * and every other test would still pass, because they build the listener by hand.
 * <p>
 * It does not show that the plugin's {@code extendedPlugins} declaration in {@code build.gradle} lets ES|QL load the extension in a real
 * installation, nor that the listener is bound to the running plugin instance. The ES|QL plugin itself is not loaded: its
 * integration test base classes are not exported to this plugin, and running them here would need a very large test classpath.
 * {@code EsqlQueryMetricsCollectorIT} in the ES|QL module covers the step from a completed query to the listener.
 */
public class ListenerRegistrationTests extends ESTestCase {

    public void testTheServiceRegistrationCreatesTheListenerOfThePlugin() {
        Settings settings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), createTempDir()).build();
        var pluginsService = new MockPluginsService(
            settings,
            TestEnvironment.newEnvironment(settings),
            List.of(EsqlUsageReportingPlugin.class)
        );

        List<? extends QueryMetricsListener> listeners = pluginsService.loadServiceProviders(QueryMetricsListener.class);

        assertEquals("exactly one listener is registered: " + listeners, 1, listeners.size());
        assertThat(listeners.get(0), instanceOf(UsageListener.class));
        // the plugin has not built its pieces, so the listener feeds the no-op accumulator: it must not fail
        listeners.get(0).onQueryCompleted(Map.of(QueryMetricsListener.CPU_NANOS, 3_000_000L));
    }

}
