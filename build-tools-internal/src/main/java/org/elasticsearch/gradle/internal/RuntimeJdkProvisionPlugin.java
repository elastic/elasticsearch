/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import org.elasticsearch.gradle.OS;
import org.elasticsearch.gradle.VersionProperties;
import org.elasticsearch.gradle.internal.info.BuildParameterExtension;
import org.elasticsearch.gradle.testclusters.TestClustersPlugin;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.provider.Provider;
import org.gradle.api.tasks.testing.Test;
import org.gradle.jvm.toolchain.JavaLanguageVersion;
import org.gradle.jvm.toolchain.JavaLauncher;
import org.gradle.jvm.toolchain.JavaToolchainService;
import org.gradle.jvm.toolchain.JvmVendorSpec;

import static org.elasticsearch.gradle.internal.util.ParamsUtils.loadBuildParams;

/**
 * Configures the JVM used to run tests and test clusters of a single project: the explicit runtime java home
 * if one is set, otherwise the bundled JDK resolved through Java toolchains. Applied per project (no cross-project access).
 */
public class RuntimeJdkProvisionPlugin implements Plugin<Project> {

    @Override
    public void apply(Project project) {
        project.getTasks().withType(Test.class).configureEach(test -> {
            BuildParameterExtension buildParams = loadBuildParams(project).get();
            if (buildParams.getIsRuntimeJavaHomeSet()) {
                test.setExecutable(buildParams.getRuntimeJavaHome().get() + "/bin/java" + (OS.current() == OS.WINDOWS ? ".exe" : ""));
            } else {
                test.getJavaLauncher().set(bundledJdkLauncher(project));
            }
        });
        project.getPlugins().withId("elasticsearch.testclusters", p -> {
            TestClustersPlugin testClustersPlugin = (TestClustersPlugin) p;
            project.getPlugins().withId("elasticsearch.internal-testclusters", internal -> {
                if (loadBuildParams(project).get().getIsRuntimeJavaHomeSet() == false) {
                    // If no runtime java home is set, use the bundled JDK for test clusters.
                    testClustersPlugin.setRuntimeJava(
                        bundledJdkLauncher(project).map(l -> l.getMetadata().getInstallationPath().getAsFile())
                    );
                }
            });
        });
    }

    private static Provider<JavaLauncher> bundledJdkLauncher(Project project) {
        // javaToolchains is only available on projects with the Java plugin applied; look it up via the extension container.
        return project.getExtensions().getByType(JavaToolchainService.class).launcherFor(spec -> {
            spec.getLanguageVersion().set(JavaLanguageVersion.of(VersionProperties.getBundledJdkMajorVersion()));
            String vendor = VersionProperties.getBundledJdkVendor();
            spec.getVendor().set("openjdk".equals(vendor) ? JvmVendorSpec.ORACLE : JvmVendorSpec.matching(vendor));
        });
    }
}
