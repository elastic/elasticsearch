/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.esql

import org.elasticsearch.gradle.fixtures.AbstractGradleInternalPluginFuncTest
import org.gradle.api.Plugin
import org.gradle.testkit.runner.TaskOutcome

class EsqlCsvSpecTestsPluginFuncTest extends AbstractGradleInternalPluginFuncTest {

    Class<? extends Plugin> pluginClassUnderTest = EsqlCsvSpecTestsPlugin

    private static final String GENERATED_DIR = 'build/generated-csv-spec-test-sources/java/org/example/test/'

    /** A manifest with three categories: core holds two spec files, small holds one and empty holds none. */
    private void writeSpecFilesAndManifest() {
        def specDir = dir("spec")
        new File(specDir, "my_tests.csv-spec") << "// dummy spec\n"
        new File(specDir, "other_tests.csv-spec") << "// dummy spec\n"
        new File(specDir, "tiny.csv-spec") << "// dummy spec\n"
        file('spec_data.yml') << """
            categories:
              core:
                indices: [a, b, c]
              small:
                indices: [a]
              empty:
                indices: [a]
            files:
              my_tests: "core"
              other_tests: "core"
              tiny: "small"
        """.stripIndent()
    }

    private void writeBuildFile() {
        buildFile << """
            apply plugin: 'java'

            // The plugin wires csvSpecTest against javaRestTest; create a minimal one.
            sourceSets {
                javaRestTest {}
            }

            esqlCsvSpecTests {
                specFilesDir = file('spec')
                specDataYml = file('spec_data.yml')
                packageName = 'org.example.test'
                variant 'EsqlSpec', 'AbstractEsqlSpecIT'
            }
        """
    }

    def "generates one IT class per category for each configured variant"() {
        given:
        writeSpecFilesAndManifest()
        writeBuildFile()

        when:
        def result = gradleRunner('generateEsqlSpecTests').build()

        then:
        result.task(':generateEsqlSpecTests').outcome == TaskOutcome.SUCCESS
        def generated = file(GENERATED_DIR).list().sort()
        generated == ['EsqlSpecCoreIT.java', 'EsqlSpecSmallIT.java']
        def core = file(GENERATED_DIR + 'EsqlSpecCoreIT.java').text
        core.contains('return readCategory("core");')
        core.contains('extends AbstractEsqlSpecIT')
        file(GENERATED_DIR + 'EsqlSpecSmallIT.java').text.contains('return readCategory("small");')
    }

    def "fails when a csv-spec file has no category"() {
        given:
        writeSpecFilesAndManifest()
        new File(dir("spec"), "orphan.csv-spec") << "// dummy spec\n"
        writeBuildFile()

        when:
        def result = gradleRunner('generateEsqlSpecTests').buildAndFail()

        then:
        result.output.contains('csv-spec files without a category')
        result.output.contains('orphan.csv-spec')
    }

    def "verifyEsqlSpecMutes accepts mutes on generated classes"() {
        given:
        writeSpecFilesAndManifest()
        writeBuildFile()
        file('muted-tests.yml').text = """
            tests:
            - class: org.example.test.EsqlSpecCoreIT
              method: test {csv-spec:my_tests.foo}
              issue: https://github.com/elastic/elasticsearch/issues/1
            - class: org.example.other.SomethingElseIT
              issue: https://github.com/elastic/elasticsearch/issues/2
        """.stripIndent()

        when:
        def result = gradleRunner('verifyEsqlSpecMutes').build()

        then:
        result.task(':verifyEsqlSpecMutes').outcome == TaskOutcome.SUCCESS
    }

    def "verifyEsqlSpecMutes fails on a mute of a class that is not generated"() {
        given:
        writeSpecFilesAndManifest()
        writeBuildFile()
        file('muted-tests.yml').text = """
            tests:
            - class: org.example.test.EsqlSpecMyTestsIT
              method: test {csv-spec:my_tests.foo}
              issue: https://github.com/elastic/elasticsearch/issues/1
        """.stripIndent()

        when:
        def result = gradleRunner('verifyEsqlSpecMutes').buildAndFail()

        then:
        result.output.contains('org.example.test.EsqlSpecMyTestsIT')
    }

    def "generateEsqlSpecTests is up-to-date when inputs have not changed"() {
        given:
        writeSpecFilesAndManifest()
        writeBuildFile()

        when:
        gradleRunner('generateEsqlSpecTests').build()
        def result = gradleRunner('generateEsqlSpecTests').build()

        then:
        result.task(':generateEsqlSpecTests').outcome == TaskOutcome.UP_TO_DATE
    }

    def "generateEsqlSpecTests is loaded from build cache after clean"() {
        given:
        writeSpecFilesAndManifest()
        writeBuildFile()

        when:
        gradleRunner('generateEsqlSpecTests', '--build-cache').build()
        gradleRunner('clean').build()
        def result = gradleRunner('generateEsqlSpecTests', '--build-cache').build()

        then:
        result.task(':generateEsqlSpecTests').outcome == TaskOutcome.FROM_CACHE
    }
}
