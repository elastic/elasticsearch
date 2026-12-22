/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import org.gradle.api.GradleException;
import org.gradle.api.provider.Provider;
import org.gradle.api.services.BuildService;
import org.gradle.api.services.BuildServiceParameters;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Shared build service for plugin metadata used by REST-test dependency wiring.
 * <p>
 * Producers register lazy plugin metadata providers during configuration, so consumers can resolve
 * module/plugin relationships without cross-project reads (required for isolated projects).
 * <p>
 * The mutable maps in this service are configuration-time-only state. On a configuration-cache hit the service
 * would be empty, which is currently safe because the esplugin/rest-test build graph is not configuration-cache
 * compatible yet.
 */
public abstract class PluginModuleRegistryService implements BuildService<BuildServiceParameters.None> {

    public static final String NAME = "elasticsearchPluginModules";

    private final ConcurrentMap<String, ModuleEntry> modulesByPath = new ConcurrentHashMap<>();

    /**
     * Registers plugin metadata for one esplugin project. The providers are only resolved when a consumer
     * looks the plugin up, so values set later in the producer's build script are picked up.
     */
    public void registerModule(String projectPath, Provider<String> pluginName, Provider<List<String>> extendedPlugins, boolean isModule) {
        Objects.requireNonNull(projectPath, "projectPath");
        Objects.requireNonNull(pluginName, "pluginName");
        Objects.requireNonNull(extendedPlugins, "extendedPlugins");

        modulesByPath.put(projectPath, new ModuleEntry(pluginName, extendedPlugins, isModule));
    }

    /**
     * Resolves the unique module project path for a plugin name.
     */
    public Optional<String> modulePath(String pluginName) {
        Objects.requireNonNull(pluginName, "pluginName");

        List<String> matchingPaths = new ArrayList<>();
        modulesByPath.forEach((path, entry) -> {
            if (entry.isModule() && pluginName.equals(entry.pluginName().get())) {
                matchingPaths.add(path);
            }
        });
        matchingPaths.sort(String::compareTo);
        if (matchingPaths.size() > 1) {
            throw new GradleException(
                "Ambiguous module plugin name ["
                    + pluginName
                    + "] is registered by projects "
                    + matchingPaths
                    + ". Module plugin names must be unique."
            );
        }

        return matchingPaths.isEmpty() ? Optional.empty() : Optional.of(matchingPaths.get(0));
    }

    /**
     * Returns extended-plugin declarations for the registered project path (module or non-module).
     */
    public List<String> extendedPlugins(String projectPath) {
        ModuleEntry entry = modulesByPath.get(projectPath);
        if (entry == null) {
            return List.of();
        }
        return entry.extendedPlugins().get();
    }

    /**
     * Returns whether any plugin metadata was registered for the project path (module or non-module plugin).
     */
    public boolean isRegistered(String projectPath) {
        return modulesByPath.containsKey(projectPath);
    }

    private record ModuleEntry(Provider<String> pluginName, Provider<List<String>> extendedPlugins, boolean isModule) {}
}
