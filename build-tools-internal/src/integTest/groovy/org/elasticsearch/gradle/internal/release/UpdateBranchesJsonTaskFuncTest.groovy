/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.release

import groovy.json.JsonSlurper

import org.elasticsearch.gradle.fixtures.AbstractGradleFuncTest
import org.gradle.testkit.runner.TaskOutcome

class UpdateBranchesJsonTaskFuncTest extends AbstractGradleFuncTest {

    def setup() {
        buildFile << """
            plugins {
              id 'elasticsearch.global-build-info'
            }
            import org.elasticsearch.gradle.internal.release.UpdateBranchesJsonTask

            tasks.register('updateBranchesJson', UpdateBranchesJsonTask)
        """
        file("branches.json").text = """
            {
              "branches": [
                { "branch": "main", "version": "9.1.0" },
                { "branch": "8.18", "version": "8.18.2" }
              ]
            }
        """
    }

    def "updates branches.json with the configuration cache enabled"() {
        when:
        def result = gradleRunner("updateBranchesJson", "--add-branch=8.19:8.19.0").build()

        then:
        result.task(":updateBranchesJson").outcome == TaskOutcome.SUCCESS
        new JsonSlurper().parse(file("branches.json")).branches == [
            [branch: 'main', version: '9.1.0'],
            [branch: '8.19', version: '8.19.0'],
            [branch: '8.18', version: '8.18.2'],
        ]
    }
}
