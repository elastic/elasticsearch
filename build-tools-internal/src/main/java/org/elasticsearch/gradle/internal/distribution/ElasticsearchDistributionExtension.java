/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.distribution;

import org.gradle.api.Project;
import org.gradle.api.artifacts.Configuration;
import org.gradle.api.provider.Provider;
import org.gradle.api.tasks.AbstractCopyTask;
import org.gradle.api.tasks.TaskProvider;

import java.io.File;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.regex.Pattern;

import static org.elasticsearch.gradle.plugin.BasePluginBuildPlugin.EXPLODED_BUNDLE_CONFIG;

public class ElasticsearchDistributionExtension {
    private static final Pattern CONFIG_BIN_REGEX_PATTERN = Pattern.compile("([^\\/]+\\/)?(config|bin)\\/.*");

    private final Project project;

    public ElasticsearchDistributionExtension(Project project) {
        this.project = project;
    }

    private Configuration moduleZip(String modulePath) {
        var moduleConfigurationCoords = Map.of("path", modulePath, "configuration", EXPLODED_BUNDLE_CONFIG);
        var dep = project.getDependencies().project(moduleConfigurationCoords);
        return project.getConfigurations().detachedConfiguration(dep);
    }

    public void copyModule(TaskProvider<? extends AbstractCopyTask> copyTask, Project module) {
        copyModule(copyTask, module.getPath());
    }

    /**
     * Copies the exploded bundle of the plugin project at {@code modulePath} into {@code modules/<name>} of the copy task.
     * The module project is only referenced by path; its plugin name is the name of the exploded bundle directory
     * it publishes, so no state of the module project is read.
     */
    public void copyModule(TaskProvider<? extends AbstractCopyTask> copyTask, String modulePath) {
        copyTask.configure(sync -> {
            var moduleConfig = moduleZip(modulePath);
            sync.dependsOn(moduleConfig);
            Callable<File> callableSingleFile = () -> moduleConfig.getSingleFile();
            Provider<String> moduleName = moduleConfig.getIncoming()
                .getArtifacts()
                .getResolvedArtifacts()
                .map(artifacts -> artifacts.iterator().next().getFile().getName());
            sync.from(callableSingleFile, spec -> {
                spec.setIncludeEmptyDirs(false);
                // these are handled separately in the log4j config tasks in the :distribution plugin
                spec.exclude("*/config/log4j2.properties");
                spec.exclude("config/log4j2.properties");

                spec.eachFile(d -> {
                    if (CONFIG_BIN_REGEX_PATTERN.matcher(d.getRelativePath().getPathString()).matches() == false) {
                        d.setRelativePath(d.getRelativePath().prepend("modules", moduleName.get()));
                    }
                });
            });
        });
    }
}
