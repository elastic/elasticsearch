/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.Environment;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.wildcard.mapper.WildcardAutomatonCache;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class WildcardTests extends ESTestCase {

    public void testRegistersTheCacheSettings() {
        assertThat(
            new Wildcard().getSettings(),
            containsInAnyOrder(
                WildcardAutomatonCache.MAX_BYTES,
                WildcardAutomatonCache.MAX_ENTRY_BYTES,
                WildcardAutomatonCache.EXPIRE_AFTER_ACCESS
            )
        );
    }

    public void testNoCacheIsCreatedByDefault() {
        ThreadPool threadPool = createComponents(Settings.EMPTY);
        verifyNoInteractions(threadPool);
    }

    public void testStatsOfTheCacheAreLoggedWhenItIsOn() {
        ThreadPool threadPool = createComponents(Settings.builder().put(WildcardAutomatonCache.MAX_BYTES.getKey(), "1mb").build());
        verify(threadPool).scheduleWithFixedDelay(any(), any(TimeValue.class), any());
    }

    private static ThreadPool createComponents(Settings settings) {
        Environment environment = mock(Environment.class);
        when(environment.settings()).thenReturn(settings);
        ThreadPool threadPool = mock(ThreadPool.class);
        Plugin.PluginServices services = mock(Plugin.PluginServices.class);
        when(services.environment()).thenReturn(environment);
        when(services.threadPool()).thenReturn(threadPool);
        new Wildcard().createComponents(services);
        return threadPool;
    }
}
