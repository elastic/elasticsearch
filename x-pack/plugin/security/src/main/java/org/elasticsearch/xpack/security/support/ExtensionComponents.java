/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.security.support;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.env.Environment;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.watcher.ResourceWatcherService;
import org.elasticsearch.xpack.core.security.SecurityExtension;
import org.elasticsearch.xpack.core.security.authc.ProfileUidLookup;
import org.elasticsearch.xpack.core.security.authc.support.UserRoleMapper;

/**
 * Implementation of {@link SecurityExtension.SecurityComponents}.
 */
public final class ExtensionComponents implements SecurityExtension.SecurityComponents {
    private final Environment environment;
    private final Client client;
    private final ClusterService clusterService;
    private final ResourceWatcherService resourceWatcherService;
    private final UserRoleMapper roleMapper;
    private final ProjectResolver projectResolver;
    private final TelemetryProvider telemetryProvider;
    // Set once the profile service exists, which is after the components are first handed to extensions
    private final SetOnce<ProfileUidLookup> profileUidLookup = new SetOnce<>();

    public ExtensionComponents(
        Environment environment,
        Client client,
        ClusterService clusterService,
        ResourceWatcherService resourceWatcherService,
        UserRoleMapper roleMapper,
        ProjectResolver projectResolver,
        TelemetryProvider telemetryProvider
    ) {
        this.environment = environment;
        this.client = client;
        this.clusterService = clusterService;
        this.resourceWatcherService = resourceWatcherService;
        this.roleMapper = roleMapper;
        this.projectResolver = projectResolver;
        this.telemetryProvider = telemetryProvider;
    }

    @Override
    public Settings settings() {
        return environment.settings();
    }

    @Override
    public Environment environment() {
        return environment;
    }

    @Override
    public Client client() {
        return client;
    }

    @Override
    public ThreadPool threadPool() {
        return client.threadPool();
    }

    @Override
    public ResourceWatcherService resourceWatcherService() {
        return resourceWatcherService;
    }

    @Override
    public ClusterService clusterService() {
        return clusterService;
    }

    @Override
    public UserRoleMapper roleMapper() {
        return roleMapper;
    }

    @Override
    public ProjectResolver projectResolver() {
        return projectResolver;
    }

    @Override
    public TelemetryProvider telemetryProvider() {
        return telemetryProvider;
    }

    public void setProfileUidLookup(ProfileUidLookup lookup) {
        profileUidLookup.set(lookup);
    }

    /**
     * The returned lookup reads the delegate when it is called, so an extension may take it before the delegate is set.
     */
    @Override
    public ProfileUidLookup profileUidLookup() {
        return (authentication, listener) -> {
            final ProfileUidLookup delegate = profileUidLookup.get();
            if (delegate == null) {
                listener.onResponse(null);
            } else {
                delegate.lookup(authentication, listener);
            }
        };
    }
}
