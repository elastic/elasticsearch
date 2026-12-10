/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.test

import org.elasticsearch.gradle.fixtures.AbstractGradleFuncTest
import org.gradle.testkit.runner.TaskOutcome

/** Checks host serialization without installing distributions or modifying the workstation. */
class DistroTestPluginFuncTest extends AbstractGradleFuncTest {

    def "destructive installation and upgrade tasks are serialized with configuration cache"() {
        given:
        internalBuild()
        subProject('plugins:analysis-icu')
        // Test tasks need non-empty class directories, but their destructive actions are replaced below.
        file('fake-classes/SomeTests.class').text = 'unused'
        file('fake-classes/PackageUpgradeTests.class').text = 'unused'
        def taskNames = [
            'destructiveDistroTest.default-deb',
            'destructiveDistroTest.default-linux-archive',
            'destructiveDistroUpgradeTest.v8.4.0.default-deb'
        ]
        buildFile << """
            apply plugin: 'elasticsearch.distro-test'

            def hostLock = file('host-lock')
            tasks.withType(Test).configureEach {
                if (name in ${taskNames.inspect()}) {
                    // Exercise the real task wiring, replacing only distribution resolution and destructive work.
                    setDependsOn([])
                    classpath = files()
                    testClassesDirs = files('fake-classes')
                    jvmArgumentProviders.clear()
                    setOnlyIf { true }
                    actions = []
                    outputs.upToDateWhen { false }
                    doLast { task ->
                        java.nio.file.Files.createDirectory(hostLock.toPath())
                        try {
                            println('packagingProbe ' + task.name)
                            Thread.sleep(500)
                        } finally {
                            java.nio.file.Files.delete(hostLock.toPath())
                        }
                    }
                }
            }
        """
        def args = taskNames + ['--parallel', '--max-workers=3', '--configuration-cache']

        when:
        def first = gradleRunner(*args).build()
        def second = gradleRunner(*args).build()

        then:
        second.output.contains('Reusing configuration cache.')
        [first, second].each { result ->
            taskNames.each { name ->
                assert result.task(":${name}").outcome == TaskOutcome.SUCCESS
                assert result.output.contains("packagingProbe ${name}")
            }
        }
    }
}
