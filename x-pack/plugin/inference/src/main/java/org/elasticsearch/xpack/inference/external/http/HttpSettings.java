/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.external.http;

import org.apache.hc.core5.http.HttpHost;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;

import java.net.InetSocketAddress;
import java.net.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class HttpSettings {
    // These settings are default scope for testing
    static final Setting<ByteSizeValue> MAX_HTTP_RESPONSE_SIZE = Setting.byteSizeSetting(
        "xpack.inference.http.max_response_size",
        ByteSizeValue.of(50, ByteSizeUnit.MB),   // default
        ByteSizeValue.ONE, // min
        ByteSizeValue.of(100, ByteSizeUnit.MB),   // max
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    // The time we wait for a connection to establish
    public static final Setting<TimeValue> CONNECTION_TIMEOUT = Setting.timeSetting(
        "xpack.inference.http.connect_timeout",
        TimeValue.timeValueSeconds(5),
        Setting.Property.NodeScope
    );

    // Upper bound for how long a leased connection can idle
    public static final Setting<TimeValue> SOCKET_TIMEOUT = Setting.timeSetting(
        "xpack.inference.http.socket_timeout",
        TimeValue.timeValueMinutes(5),
        TimeValue.timeValueSeconds(1),
        Setting.Property.NodeScope
    );

    private volatile ByteSizeValue maxResponseSize;
    private final int connectionTimeout;
    private final ProxySettings proxySettings;

    public HttpSettings(Settings settings, ClusterService clusterService) {
        Objects.requireNonNull(clusterService);
        Objects.requireNonNull(settings);
        maxResponseSize = MAX_HTTP_RESPONSE_SIZE.get(settings);
        connectionTimeout = Math.toIntExact(CONNECTION_TIMEOUT.get(settings).getMillis());
        proxySettings = ProxySettings.fromSettings(settings);

        clusterService.getClusterSettings().addSettingsUpdateConsumer(MAX_HTTP_RESPONSE_SIZE, this::setMaxResponseSize);
    }

    public ByteSizeValue getMaxResponseSize() {
        return maxResponseSize;
    }

    public Duration connectionTimeoutDuration() {
        return Duration.ofMillis(connectionTimeout);
    }

    public ProxySettings proxy() {
        return proxySettings;
    }

    private void setMaxResponseSize(ByteSizeValue maxResponseSize) {
        this.maxResponseSize = maxResponseSize;
    }

    public static List<Setting<?>> getSettingsDefinitions() {
        final List<Setting<?>> settings = new ArrayList<>();

        settings.addAll(List.of(MAX_HTTP_RESPONSE_SIZE, CONNECTION_TIMEOUT, SOCKET_TIMEOUT));
        settings.addAll(ProxySettings.getSettingsDefinitions());

        return settings;
    }

    /**
     * The forward proxy that outbound inference requests are sent through, or tunneled through using {@code CONNECT} when the inference
     * provider is reached over HTTPS.
     *
     * @param host the address of the proxy
     * @param port the port the proxy listens on
     */
    public record ProxySettings(String host, int port) {
        /**
         * The scheme used to connect to the proxy. This is deliberately not configurable: an {@code https} proxy would require layering
         * the provider's TLS session on top of the TLS connection to the proxy, which the Apache HTTP client does not support (a
         * connection only supports a single TLS session, see {@code InternalDataChannel#startTls} in httpcore5 and
         * <a href="https://issues.apache.org/jira/browse/HTTPCLIENT-2369">HTTPCLIENT-2369</a>).
         */
        public static final String SCHEME = "http";

        public static final String INFERENCE_PROXY_HOST_KEY = "xpack.inference.http.proxy.host";
        public static final String INFERENCE_PROXY_PORT_KEY = "xpack.inference.http.proxy.port";

        // These settings are default scope for testing
        static final Setting<String> INFERENCE_PROXY_HOST = Setting.simpleString(INFERENCE_PROXY_HOST_KEY, Setting.Property.NodeScope);

        static final Setting<Integer> INFERENCE_PROXY_PORT = Setting.intSetting(
            INFERENCE_PROXY_PORT_KEY,
            80,
            1,
            0xFFFF,
            Setting.Property.NodeScope
        );

        /**
         * @return the proxy settings, or {@code null} if no proxy host is configured
         */
        public static ProxySettings fromSettings(Settings settings) {
            var host = INFERENCE_PROXY_HOST.get(settings);
            if (Strings.hasText(host) == false) {
                return null;
            }
            return new ProxySettings(host, INFERENCE_PROXY_PORT.get(settings));
        }

        /**
         * @return the proxy in the form the Apache HTTP clients expect
         */
        public HttpHost toHttpHost() {
            return new HttpHost(SCHEME, host, port);
        }

        /**
         * @return the proxy in the form clients built on {@link java.net.HttpURLConnection} expect
         */
        public Proxy toJavaNetProxy() {
            // unresolved so that the proxy's address is looked up when a connection is made, not when this object is created
            return new Proxy(Proxy.Type.HTTP, InetSocketAddress.createUnresolved(host, port));
        }

        public static List<Setting<?>> getSettingsDefinitions() {
            return List.of(INFERENCE_PROXY_HOST, INFERENCE_PROXY_PORT);
        }
    }
}
