/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.common.amazon;

import software.amazon.awssdk.http.nio.netty.ProxyConfiguration;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.inference.external.http.HttpSettings;

/**
 * Translates the inference proxy settings into the proxy configuration of the AWS SDK's Netty HTTP client, so that every AWS backed
 * inference service routes its requests through the proxy in the same way.
 */
public final class AwsProxyConfiguration {

    private AwsProxyConfiguration() {}

    /**
     * @param proxySettings the optional proxy settings
     * @return the proxy configuration to pass to the AWS SDK HTTP client builder, or {@code null} if no proxy is configured
     */
    @Nullable
    public static ProxyConfiguration from(@Nullable HttpSettings.ProxySettings proxySettings) {
        if (proxySettings == null) {
            return null;
        }
        return ProxyConfiguration.builder()
            .scheme(HttpSettings.ProxySettings.SCHEME)
            .host(proxySettings.host())
            .port(proxySettings.port())
            .build();
    }
}
