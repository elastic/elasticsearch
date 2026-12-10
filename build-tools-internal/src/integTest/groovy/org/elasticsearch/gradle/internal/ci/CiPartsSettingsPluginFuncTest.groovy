/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci

import org.elasticsearch.gradle.fixtures.AbstractGradleFuncTest

/**
 * Covers the {@code ciParts} block of {@code settings.gradle}: the part tasks of every declared suite in every project with
 * lifecycle tasks, a generate task per suite in the root project, and the warning for a project that has a suite's root
 * task but that the suite's assignment does not place. Runs with the configuration cache (see
 * {@link AbstractGradleFuncTest}) and, where noted, with isolated projects.
 */
class CiPartsSettingsPluginFuncTest extends AbstractGradleFuncTest {

    private static final String ISOLATED_PROJECTS = "-Dorg.gradle.unsafe.isolated-projects=true"

    def setup() {
        // a suite of every project's check and one of the projects that have bcUpgradeTest, as in the real build
        settingsFile.text = """
            plugins {
              id 'elasticsearch.ci-parts-settings'
            }
            rootProject.name = 'hello-world'
            ciParts {
              suites {
                check {
                  partTaskPrefix = 'checkPart'
                  rootTask = 'check'
                  directory = '.ci/test-parts'
                  assembles = true
                  generateTaskName = 'generateCiPartAssignment'
                }
                bcUpgradeTest {
                  partTaskPrefix = 'bcUpgradeTestPart'
                  rootTask = 'bcUpgradeTest'
                  directory = '.ci/test-parts/bc-upgrade'
                }
              }
            }
        """
        assignment(".ci/test-parts", new CiPartAssignment(3, [(":lib"): 2, (":upgrade"): 3]))
        assignment(".ci/test-parts/bc-upgrade", new CiPartAssignment(2, [(":upgrade"): 1]))
        subProject(":lib") << "plugins { id 'base' }\n"
        subProject(":upgrade") << "plugins { id 'base' }\ntasks.register('bcUpgradeTest')\n"
        // in neither assignment
        subProject(":new-upgrade") << "plugins { id 'base' }\ntasks.register('bcUpgradeTest')\n"
    }

    def "registers the part tasks of every declared suite"() {
        expect:
        // one build runs the part tasks of one suite
        with(gradleRunner(":lib:checkPart2", "--dry-run", ISOLATED_PROJECTS).build().output) {
            contains(":lib:check SKIPPED")
        }
        with(gradleRunner(":lib:checkPart1", ":lib:checkPart3", "--dry-run").build().output) {
            contains(":lib:checkPart1 SKIPPED")
            contains(":lib:check ") == false
        }
        with(gradleRunner(":upgrade:bcUpgradeTestPart1", "--dry-run", ISOLATED_PROJECTS).build().output) {
            contains(":upgrade:bcUpgradeTest SKIPPED")
        }
        with(gradleRunner(":upgrade:bcUpgradeTestPart2", "--dry-run").build().output) {
            contains(":upgrade:bcUpgradeTestPart2 SKIPPED")
            contains(":upgrade:bcUpgradeTest ") == false
        }
    }

    def "warns about a project that has the root task of a suite whose assignment does not place it"() {
        when:
        def result = gradleRunner("checkPart1", "checkPart2", "checkPart3", "--dry-run").build()

        then:
        result.output.contains(":new-upgrade:check SKIPPED")
        result.output.contains("Project [:new-upgrade] is not in [.ci/test-parts/assignment.json]")
        result.output.contains("Project [:lib] is not in") == false

        when:
        result = gradleRunner("bcUpgradeTestPart1", "bcUpgradeTestPart2", "--dry-run").build()

        then:
        result.output.contains(":new-upgrade:bcUpgradeTest SKIPPED")
        result.output.contains("Project [:new-upgrade] is not in [.ci/test-parts/bc-upgrade/assignment.json]")
        // :lib has no bcUpgradeTest, so it is not in the suite, placed or not
        result.output.contains("Project [:lib] is not in") == false
        result.output.contains("Project [:upgrade] is not in") == false
    }

    def "warns once, in the part that runs it, about a project with BWC tasks that the BWC assignment does not place"() {
        given:
        settingsFile << """
            ciParts { suites { bwcTest { partTaskPrefix = 'bwcTestPart'; rootTask = 'bwcTest'; directory = '.ci/test-parts/bwc'; versioned = true } } }
        """
        assignment(".ci/test-parts/bwc", new CiPartAssignment(3, [(":upgrade"): 1]))
        subProject(":new-bwc") << "plugins { id 'base' }\ntasks.register('v9.1.0#bwcTest')\n"
        int home = readAssignment(".ci/test-parts/bwc").homePart(":new-bwc")

        when:
        def result = gradleRunner("v9.1.0#bwcTestPart1", "v9.1.0#bwcTestPart2", "v9.1.0#bwcTestPart3", "--dry-run").build()

        then:
        result.output.contains(":new-bwc:v9.1.0#bwcTest SKIPPED")
        def warning = "Project [:new-bwc] is not in [.ci/test-parts/bwc/assignment.json]; CI part [" + home + "] runs it"
        result.output.count(warning) == 1
        result.output.count("Project [:new-bwc] is not in [.ci/test-parts/bwc/assignment.json]") == 1
    }

    def "registers a generate task per suite that only keeps the durations of projects in the build"() {
        given:
        file(".ci/test-parts/config.json").text = '{ "parts": 2, "workers": 4 }'
        file(".ci/test-parts/durations.json").text = '''
            { "tests": { ":lib:test": 600, ":upgrade:test": 590, ":gone:test": 30 }, "projects": { ":lib": 10 } }
        '''
        file(".ci/test-parts/bc-upgrade/config.json").text = '{ "parts": 2, "workers": 4 }'
        file(".ci/test-parts/bc-upgrade/durations.json").text = '''
            { "tests": { ":upgrade:bcUpgradeTest": 600, ":new-upgrade:bcUpgradeTest": 300 } }
        '''

        when:
        def result = gradleRunner("generateCiPartAssignment", "generateBcUpgradeTestPartAssignment", ISOLATED_PROJECTS).build()

        then:
        result.output.contains("Left out the durations of 1 projects that are not in the build (removed or renamed): [:gone]")
        with(readAssignment(".ci/test-parts")) {
            parts() == 2
            projects().keySet() == [":lib", ":upgrade"] as Set
            homePart(":lib") != homePart(":upgrade")
        }
        with(readAssignment(".ci/test-parts/bc-upgrade")) {
            projects().keySet() == [":new-upgrade", ":upgrade"] as Set
        }
    }

    def "a suite without a required property fails the build with its name"() {
        given:
        settingsFile << "ciParts { suites { broken { partTaskPrefix = 'brokenPart'; rootTask = 'check' } } }\n"

        when:
        def result = gradleRunner("help").buildAndFail()

        then:
        result.output.contains("CI part suite [broken] in settings.gradle needs a [directory]")
    }

    private void assignment(String dir, CiPartAssignment assignment) {
        file("$dir/assignment.json").text = assignment.toJson()
    }

    private CiPartAssignment readAssignment(String dir) {
        return CiPartAssignment.parse(file("$dir/assignment.json").text)
    }
}
