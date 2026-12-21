/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.external.http;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;

import java.util.Arrays;

import static org.elasticsearch.xpack.inference.Utils.mockClusterService;
import static org.elasticsearch.xpack.inference.external.http.HttpSettings.ProxySettings.INFERENCE_PROXY_HOST_KEY;
import static org.elasticsearch.xpack.inference.external.http.HttpSettings.ProxySettings.INFERENCE_PROXY_PORT_KEY;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class HttpSettingsTests extends ESTestCase {

    public void testProxy_IsNull_WhenNoHostIsConfigured() {
        assertThat(createHttpSettings(Settings.EMPTY).proxy(), nullValue());
    }

    public void testProxy_IsNull_WhenHostIsEmpty() {
        var settings = Settings.builder().put(INFERENCE_PROXY_HOST_KEY, "").put(INFERENCE_PROXY_PORT_KEY, 3128).build();

        assertThat(createHttpSettings(settings).proxy(), nullValue());
    }

    public void testProxy_IsNull_WhenOnlyPortIsConfigured() {
        var settings = Settings.builder().put(INFERENCE_PROXY_PORT_KEY, 3128).build();

        assertThat(createHttpSettings(settings).proxy(), nullValue());
    }

    public void testProxy_DefaultsToPort80() {
        var proxy = createHttpSettings(Settings.builder().put(INFERENCE_PROXY_HOST_KEY, "proxy.example.com").build()).proxy();

        assertThat(proxy.host(), is("proxy.example.com"));
        assertThat(proxy.port(), is(80));
    }

    public void testProxy_UsesConfiguredPort() {
        var port = randomIntBetween(1, 0xFFFF);
        var settings = Settings.builder().put(INFERENCE_PROXY_HOST_KEY, "proxy.example.com").put(INFERENCE_PROXY_PORT_KEY, port).build();

        var proxy = createHttpSettings(settings).proxy();

        assertThat(proxy.host(), is("proxy.example.com"));
        assertThat(proxy.port(), is(port));
    }

    public void testProxyPortSetting_ReportsTheEffectiveDefault() {
        assertThat(HttpSettings.ProxySettings.INFERENCE_PROXY_PORT.get(Settings.EMPTY), is(80));
    }

    public void testConstructor_RejectsOutOfRangeProxyPort() {
        for (var port : Arrays.asList(0, -1, 0xFFFF + 1)) {
            var settings = Settings.builder()
                .put(INFERENCE_PROXY_HOST_KEY, "proxy.example.com")
                .put(INFERENCE_PROXY_PORT_KEY, port)
                .build();

            var exception = expectThrows(IllegalArgumentException.class, () -> createHttpSettings(settings));

            assertThat(exception.getMessage(), containsString(INFERENCE_PROXY_PORT_KEY));
        }
    }

    public void testGetSettingsDefinitions_IncludesProxySettings() {
        var keys = HttpSettings.getSettingsDefinitions().stream().map(Setting::getKey).toList();

        assertThat(keys, hasItems(INFERENCE_PROXY_HOST_KEY, INFERENCE_PROXY_PORT_KEY));
        // the proxy scheme is not configurable, only http proxies are supported
        assertThat(keys, not(hasItem("xpack.inference.http.proxy.scheme")));
    }

    private static HttpSettings createHttpSettings(Settings settings) {
        return new HttpSettings(settings, mockClusterService(settings));
    }
}
