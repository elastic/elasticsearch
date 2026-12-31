/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal

import org.elasticsearch.gradle.fixtures.AbstractProjectBuilderPluginSpec
import org.elasticsearch.gradle.internal.info.BuildParameterExtension
import org.elasticsearch.gradle.internal.info.BuildParameterService
import org.gradle.api.Project
import org.gradle.api.plugins.JavaPlugin
import org.gradle.api.provider.ProviderFactory
import org.gradle.testfixtures.ProjectBuilder
import org.gradle.api.tasks.testing.Test

class RuntimeJdkProvisionPluginSpec extends AbstractProjectBuilderPluginSpec {

    @Override
    Class<RuntimeJdkProvisionPlugin> getPluginClassUnderTest() {
        return RuntimeJdkProvisionPlugin
    }

    def "test tasks use the explicit runtime java home when set"() {
        given:
        def runtimeHome = new File("/opt/runtime-jdk")
        def project = javaProject(Stub(BuildParameterExtension) {
            getIsRuntimeJavaHomeSet() >> true
            getRuntimeJavaHome() >> { projectProviders.provider { runtimeHome } }
        })

        when:
        def test = (Test) project.tasks.getByName(JavaPlugin.TEST_TASK_NAME)

        then:
        test.executable.startsWith("${runtimeHome}/bin/java")
    }

    def "test tasks keep the default executable when no runtime java home is set"() {
        given:
        def project = javaProject(Stub(BuildParameterExtension) {
            getIsRuntimeJavaHomeSet() >> false
        })

        when:
        def test = (Test) project.tasks.getByName(JavaPlugin.TEST_TASK_NAME)

        then:
        // the bundled JDK is wired through the (lazily provisioned) javaLauncher, so executable is not overridden
        test.executable == null
    }

    private Project javaProject(BuildParameterExtension params) {
        def project = ProjectBuilder.builder().withName("lib").build()
        projectProviders = project.providers
        project.gradle.sharedServices.registerIfAbsent("buildParams", BuildParameterService) { spec ->
            spec.parameters.buildParams.set(params)
        }
        project.pluginManager.apply(JavaPlugin)
        applyPluginUnderTest(project)
        return project
    }

    private ProviderFactory projectProviders
}
