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

class EsqlQaFixturesPluginFuncTest extends AbstractGradleInternalPluginFuncTest {

    Class<? extends Plugin> pluginClassUnderTest = EsqlQaFixturesPlugin

    def setup() {
        // Stands in for :x-pack:plugin:esql:qa:server. The fake compressed generator copies each text fixture to
        // <name>.gz under the output root, so the test can check the wiring without the compression libraries.
        subProject(':generator') << """
            apply plugin: 'java'
            configurations.consumable('compressedFixtureGeneratorElements') {
              outgoing.artifact(tasks.named('compileJava').flatMap { it.destinationDirectory }) {
                type = 'directory'
              }
            }
            configurations.consumable('parquetFixtureGeneratorElements') {
              outgoing.artifact(tasks.named('compileJava').flatMap { it.destinationDirectory }) {
                type = 'directory'
              }
            }
        """
        file('generator/src/main/java/org/elasticsearch/xpack/esql/datasources/CompressedFixtureGenerator.java').text = """
            package org.elasticsearch.xpack.esql.datasources;

            import java.nio.file.Files;
            import java.nio.file.Path;
            import java.util.stream.Stream;

            public class CompressedFixtureGenerator {
                public static void main(String[] args) throws Exception {
                    Path out = Path.of(args[0]).resolve("iceberg-fixtures");
                    for (int i = 1; i < args.length; i++) {
                        Path in = Path.of(args[i]).resolve("iceberg-fixtures");
                        try (Stream<Path> files = Files.walk(in)) {
                            for (Path file : files.filter(Files::isRegularFile).toList()) {
                                Path target = out.resolve(in.relativize(file).toString() + ".gz");
                                Files.createDirectories(target.getParent());
                                Files.copy(file, target);
                            }
                        }
                    }
                }
            }
        """.stripIndent()

        buildFile << """
            apply plugin: 'java'

            sourceSets {
              javaRestTest {}
              csvSpecTest {}
            }

            def fixtureRoot = layout.buildDirectory.dir('fixture-root')
            tasks.register('prepareFixtures') {
              outputs.dir(fixtureRoot)
              doLast {
                def csv = fixtureRoot.get().file('iceberg-fixtures/standalone/employees.csv').asFile
                csv.parentFile.mkdirs()
                csv.text = 'emp_no:integer\\n1\\n'
              }
            }

            esqlQaFixtures {
              generatorProject = ':generator'
              compressedTextFixtures {
                roots.from(fixtureRoot)
                roots.builtBy 'prepareFixtures'
              }
            }
        """
    }

    def "adds the compressed text fixtures to the test resources"() {
        when:
        def result = gradleRunner('processCsvSpecTestResources', 'processJavaRestTestResources').build()

        then:
        result.task(':prepareFixtures').outcome == TaskOutcome.SUCCESS
        result.task(':generateCompressedTextFixtures').outcome == TaskOutcome.SUCCESS
        file('build/resources/csvSpecTest/iceberg-fixtures/standalone/employees.csv.gz').text == 'emp_no:integer\n1\n'
        file('build/resources/javaRestTest/iceberg-fixtures/standalone/employees.csv.gz').exists()
    }

    def "fails with a clear message when generatorProject is not set"() {
        given:
        buildFile << """
            esqlQaFixtures {
              generatorProject = null
            }
        """

        when:
        def result = gradleRunner('generateCompressedTextFixtures').buildAndFail()

        then:
        result.output.contains('esqlQaFixtures.generatorProject must be set in :')
    }

    def "compressed text fixtures are up-to-date when inputs have not changed"() {
        when:
        gradleRunner('processCsvSpecTestResources').build()
        def result = gradleRunner('processCsvSpecTestResources').build()

        then:
        result.task(':generateCompressedTextFixtures').outcome == TaskOutcome.UP_TO_DATE
    }

    def "registers one parquet task per codec and fixture"() {
        given:
        buildFile << """
            esqlQaFixtures {
              parquetCodecFixtures {
                csvDir = file('csv')
                outputDir = layout.buildDirectory.dir('parquet-fixtures/iceberg-fixtures')
                csvFixtures = ['employees', 'books']
              }
            }
        """

        when:
        def result = gradleRunner('generateParquetCodecFixtures', '--dry-run').build()

        then:
        ['snappy', 'gzip', 'zstd', 'lz4raw'].each { codec ->
            assert result.output.contains(":generateParquet_employees_${codec} SKIPPED")
            assert result.output.contains(":generateParquet_books_${codec} SKIPPED")
        }
        result.output.contains(':generateMultifileSplitParquet_employees_gzip SKIPPED')
        result.output.contains(':generateMultifileSplitParquet_employees_zstd SKIPPED')
        result.output.contains(':generateMultifileSplitParquet_employees_snappy SKIPPED') == false
    }

    def "parquetCodecFixtures can only be configured once"() {
        given:
        buildFile << """
            esqlQaFixtures {
              parquetCodecFixtures { csvDir = file('csv'); outputDir = file('out'); csvFixtures = ['a'] }
              parquetCodecFixtures { csvDir = file('csv'); outputDir = file('out'); csvFixtures = ['b'] }
            }
        """

        when:
        def result = gradleRunner('help').buildAndFail()

        then:
        result.output.contains('parquetCodecFixtures can only be configured once')
    }
}
