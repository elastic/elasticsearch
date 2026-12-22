/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.jinaai;

import org.apache.hc.core5.net.URIBuilder;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.ModelSecrets;
import org.elasticsearch.inference.TaskSettings;
import org.elasticsearch.xpack.inference.external.action.ExecutableAction;
import org.elasticsearch.xpack.inference.services.RateLimitGroupingModel;
import org.elasticsearch.xpack.inference.services.ServiceUtils;
import org.elasticsearch.xpack.inference.services.jinaai.action.JinaAIActionVisitor;
import org.elasticsearch.xpack.inference.services.settings.DefaultSecretSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;

import java.net.URI;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.inference.external.request.RequestUtils.buildUri;

public abstract class JinaAIModel extends RateLimitGroupingModel {

    /**
     * Resolves the endpoint to call. An explicit {@code uri} (used by tests) wins over the {@code url} service setting, which in turn
     * wins over the default JinaAI endpoint for the task.
     */
    protected static URI resolveUri(@Nullable String uri, JinaAIServiceSettings serviceSettings, URIBuilder defaultUriBuilder) {
        var explicitUri = ServiceUtils.createOptionalUri(uri);
        if (explicitUri != null) {
            return explicitUri;
        }
        if (serviceSettings.url() != null) {
            return serviceSettings.url();
        }
        return buildUri(JinaAIService.NAME, defaultUriBuilder::build);
    }

    private final URI uri;

    public JinaAIModel(ModelConfigurations configurations, ModelSecrets secrets, URI uri) {
        super(configurations, secrets);
        this.uri = uri;
    }

    protected JinaAIModel(JinaAIModel model, TaskSettings taskSettings) {
        super(model, taskSettings);
        uri = model.uri();
    }

    protected JinaAIModel(JinaAIModel model, JinaAIServiceSettings serviceSettings) {
        super(model, serviceSettings);
        uri = model.uri();
    }

    @Override
    public JinaAIServiceSettings getServiceSettings() {
        return (JinaAIServiceSettings) super.getServiceSettings();
    }

    @Override
    public DefaultSecretSettings getSecretSettings() {
        return (DefaultSecretSettings) super.getSecretSettings();
    }

    public SecureString apiKey() {
        return ServiceUtils.apiKey(getSecretSettings());
    }

    public URI uri() {
        return uri;
    }

    /**
     * Rate limits mirror the quota of the server being called. Requests to the default JinaAI endpoints are grouped by API key. A custom
     * {@code url} points at a different server with its own capacity, so the full url is part of the grouping: endpoints with different
     * urls do not throttle each other, even when they share an API key (self-hosted servers are often configured with the same
     * placeholder key). This also means that endpoints for different tasks on the same self-hosted server, whose urls differ only in
     * their path, are rate limited separately.
     */
    @Override
    public int rateLimitGroupingHash() {
        var url = getServiceSettings().url();
        if (url == null) {
            return apiKey().hashCode();
        }
        return Objects.hash(apiKey(), url);
    }

    @Override
    public RateLimitSettings rateLimitSettings() {
        return getServiceSettings().rateLimitSettings();
    }

    public abstract ExecutableAction accept(JinaAIActionVisitor creator, Map<String, Object> taskSettings);
}
