/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.precommit

import org.elasticsearch.gradle.fixtures.AbstractGradleInternalPluginFuncTest
import org.elasticsearch.gradle.fixtures.LocalRepositoryFixture
import org.elasticsearch.gradle.internal.conventions.precommit.PrecommitPlugin
import org.gradle.testkit.runner.TaskOutcome
import org.junit.ClassRule
import spock.lang.Shared
import spock.lang.Unroll

class TestingConventionsPrecommitPluginFuncTest extends AbstractGradleInternalPluginFuncTest {

    Class<? extends PrecommitPlugin> pluginClassUnderTest = TestingConventionsPrecommitPlugin.class

    @Shared
    @ClassRule
    public LocalRepositoryFixture repository = new LocalRepositoryFixture()

    def setupSpec() {
        repository.generateJar('org.apache.lucene', 'tests.util', "1.0",
                "org.apache.lucene.tests.util.LuceneTestCase",
                "org.elasticsearch.test.ESSingleNodeTestCase",
                "org.elasticsearch.test.rest.yaml.ESClientYamlSuiteTestCase",
                "org.elasticsearch.test.AbstractMultiClustersTestCase"
        )
        repository.generateInheritedAnnotations('org.apache.lucene', 'tests.util', "1.0",
                "org.apache.lucene.tests.util.LuceneTestCase\$SuppressReproduceLine"
        )
        repository.generateJar('org.junit', 'junit', "4.42",
                "org.junit.Assert", "org.junit.Test"
        )
    }

    def setup() {
        repository.configureBuild(buildFile)
    }

    def "skips convention check if no tests available"() {
        given:
        buildFile << """
        apply plugin:'java'
        """
        when:
        def result = gradleRunner("precommit").build()

        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.NO_SOURCE
        result.task(":testingConventions").outcome == TaskOutcome.UP_TO_DATE
    }

    def "testing convention tasks are cacheable and uptodate"() {
        given:
        simpleJavaBuild()
        testClazz("org.acme.valid.SomeTests", "org.apache.lucene.tests.util.LuceneTestCase") {
            """
            public void testMe() {
            }
            """
        }
        when:
        gradleRunner("clean", "precommit", "--build-cache").build()
        def result = gradleRunner("clean", "precommit", "--build-cache").build()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.FROM_CACHE
        result.task(":testingConventions").outcome == TaskOutcome.UP_TO_DATE

        when:
        result = gradleRunner("precommit").build()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.UP_TO_DATE
        result.task(":testingConventions").outcome == TaskOutcome.UP_TO_DATE
    }

    def "checks base class convention"() {
        given:
        simpleJavaBuild()
        testClazz("org.acme.valid.SomeTests", "org.apache.lucene.tests.util.LuceneTestCase") {
            """
            public void testMe() {
            }
            """
        }
        when:
        def result = gradleRunner("precommit").build()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.SUCCESS
        result.task(":testingConventions").outcome == TaskOutcome.SUCCESS

        when:
        testClazz("org.acme.InvalidTests") {
            """
            public void testMe() {
            }
            """
        }
        result = gradleRunner("precommit").buildAndFail()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.FAILED

        assertOutputContains(result.getOutput(), """\
            * What went wrong:
            Execution failed for task ':testTestingConventions' (registered by plugin class 'org.elasticsearch.gradle.internal.precommit.TestingConventionsPrecommitPlugin').
            > A failure occurred while executing org.elasticsearch.gradle.internal.precommit.TestingConventionsCheckTask\$TestingConventionsCheckWorkAction
               > Following test classes do not extend any supported base class:
                 \torg.acme.InvalidTests""".stripIndent()
        )

        and: "problems report contains testing-conventions violations"
        assertProblemsReportContains("Testing Conventions")
        assertProblemsReportContainsProblem("Missing test base class")
        assertProblemsReportSeverity("Missing test base class", "ERROR")
        def diagnostics = problemsReportDiagnostics()
        diagnostics.any { it.contextualLabel?.contains("org.acme.InvalidTests") }
    }

    def "checks naming convention"() {
        given:
        simpleJavaBuild()
        buildFile << """
        tasks.named('testTestingConventions').configure {
            suffix 'UnitTest'
        }
        """

        testClazz("org.acme.valid.SomeNameMissmatchingTest", "org.apache.lucene.tests.util.LuceneTestCase") {
            """
            public void testMe() {
            }
            """
        }

        testClazz("org.acme.valid.SomeMatchingUnitTest", "org.apache.lucene.tests.util.LuceneTestCase") {
            """
            public void testMe() {
            }
            """
        }

        when:
        def result = gradleRunner("precommit").buildAndFail()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.FAILED
        assertOutputContains(result.getOutput(), """\
            * What went wrong:
            Execution failed for task ':testTestingConventions' (registered by plugin class 'org.elasticsearch.gradle.internal.precommit.TestingConventionsPrecommitPlugin').
            > A failure occurred while executing org.elasticsearch.gradle.internal.precommit.TestingConventionsCheckTask\$TestingConventionsCheckWorkAction
               > Following test classes do not match naming convention to use suffix 'UnitTest':
                 \torg.acme.valid.SomeNameMissmatchingTest""".stripIndent()
        )

        and: "problems report contains invalid-suffix violations"
        assertProblemsReportContains("Testing Conventions")
        assertProblemsReportContainsProblem("Invalid test class suffix")
    }

    def "provided base classes do not need match naming convention"() {
        given:
        simpleJavaBuild()
        buildFile << """
        tasks.named('testTestingConventions').configure {
            baseClass 'org.acme.SomeCustomTestBaseClass'
        }
        """

        testClazz("org.acme.SomeCustomTestBaseClass", "org.junit.Assert")
        testClazz("org.acme.valid.SomeNameMatchingTests", "org.acme.SomeCustomTestBaseClass") {
            """
            public void testMe() {
            }
            """
        }

        when:
        def result = gradleRunner("precommit").build()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.SUCCESS
    }

    def "test classes must not run with the plain randomized runner"() {
        given:
        simpleJavaBuild()
        runnerClasses()
        runWithClazz("org.acme.valid.SomeTests", "org.elasticsearch.test.junit.runner.ESRandomizedRunner")
        // @RunWith is inherited, the subclass of a class with the right runner is fine as well
        file("src/test/java/org/acme/valid/InheritingTests.java").text = """
            package org.acme.valid;
            public class InheritingTests extends SomeTests {}
        """.stripIndent()

        when:
        def result = gradleRunner("precommit").build()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.SUCCESS

        when:
        runWithClazz("org.acme.PlainTests", "com.carrotsearch.randomizedtesting.RandomizedRunner")
        file("src/test/java/org/acme/InheritingPlainTests.java").text = """
            package org.acme;
            public class InheritingPlainTests extends PlainTests {}
        """.stripIndent()
        result = gradleRunner("precommit").buildAndFail()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.FAILED
        result.output.contains("Following test classes run with the plain RandomizedRunner, use ESRandomizedRunner instead:")
        result.output.contains("org.acme.PlainTests")
        result.output.contains("org.acme.InheritingPlainTests")
        assertProblemsReportContainsProblem("Plain randomized runner")

        when: "the project opts out"
        buildFile << """
        tasks.named('testTestingConventions').configure {
            allowPlainRandomizedRunner = true
        }
        """
        result = gradleRunner("precommit").build()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.SUCCESS
    }

    def "test classes run by ESRandomizedRunner must suppress the reproduce line of Lucene"() {
        given:
        simpleJavaBuild()
        runnerClasses()
        runWithClazz("org.acme.valid.SomeTests", "org.elasticsearch.test.junit.runner.ESRandomizedRunner")
        // the annotation is inherited, the subclass of an annotated class is fine as well
        file("src/test/java/org/acme/valid/InheritingTests.java").text = """
            package org.acme.valid;
            public class InheritingTests extends SomeTests {}
        """.stripIndent()
        // the rule is about the runner of the Elasticsearch tests, which is the one that prints the line itself
        runWithClazz("org.acme.valid.PlainRunnerTests", "com.carrotsearch.randomizedtesting.RandomizedRunner", false)
        // and about the classes that have Lucene print one as well, which are the ones that extend LuceneTestCase. This one is not a test
        // of the conventions, so it can be left without a base class
        file("src/test/java/org/acme/valid/NotLuceneHelper.java").text = """
            package org.acme.valid;
            @org.junit.runner.RunWith(org.elasticsearch.test.junit.runner.ESRandomizedRunner.class)
            public class NotLuceneHelper {}
        """.stripIndent()
        buildFile << """
        tasks.named('testTestingConventions').configure {
            allowPlainRandomizedRunner = true
        }
        """

        when:
        def result = gradleRunner("precommit").build()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.SUCCESS

        when:
        runWithClazz("org.acme.UnsuppressedTests", "org.elasticsearch.test.junit.runner.ESRandomizedRunner", false)
        file("src/test/java/org/acme/InheritingUnsuppressedTests.java").text = """
            package org.acme;
            public class InheritingUnsuppressedTests extends UnsuppressedTests {}
        """.stripIndent()
        result = gradleRunner("precommit").buildAndFail()
        then:
        result.task(":testTestingConventions").outcome == TaskOutcome.FAILED
        result.output.contains("Following test classes run with ESRandomizedRunner")
        result.output.contains("must be annotated with @LuceneTestCase.SuppressReproduceLine")
        result.output.contains("org.acme.UnsuppressedTests")
        result.output.contains("org.acme.InheritingUnsuppressedTests")
        result.output.contains("org.acme.valid.SomeTests") == false
        result.output.contains("org.acme.valid.PlainRunnerTests") == false
        result.output.contains("org.acme.valid.NotLuceneHelper") == false
        assertProblemsReportContainsProblem("Lucene reproduce line")
    }

    @Unroll
    def "applies conventions on #sourceSetName tests"() {
        given:
        clazz(dir("src/${sourceSetName}/java"), "org.elasticsearch.test.ESIntegTestCase")
        clazz(dir("src/${sourceSetName}/java"), "org.elasticsearch.test.rest.ESRestTestCase")
        buildFile << """
        import org.elasticsearch.gradle.internal.precommit.TestingConventionsCheckTask
        apply plugin:'$pluginName'

        dependencies {
            ${sourceSetName}Implementation "org.apache.lucene:tests.util:1.0"
            ${sourceSetName}Implementation "org.junit:junit:4.42"
        }
        tasks.withType(TestingConventionsCheckTask).configureEach {
            suffix 'IT'
            suffix 'Tests'
        }
        """

        clazz(dir("src/${sourceSetName}/java"), "org.acme.valid.SomeMatchingIT", "org.elasticsearch.test.ESIntegTestCase") {
            """
            public void testMe() {}
            """
        }

        clazz(dir("src/${sourceSetName}/java"), "org.acme.valid.SomeNonMatchingTest", "org.elasticsearch.test.ESIntegTestCase") {
            """
            public void testMe() {}
            """
        }

        when:
        def result = gradleRunner("testingConventions").buildAndFail()
        then:
        result.task(taskName).outcome == TaskOutcome.FAILED
        assertOutputContains(result.getOutput(), """\
            * What went wrong:
            Execution failed for task '${taskName}' (registered by plugin class 'org.elasticsearch.gradle.internal.precommit.TestingConventionsPrecommitPlugin').
            > A failure occurred while executing org.elasticsearch.gradle.internal.precommit.TestingConventionsCheckTask\$TestingConventionsCheckWorkAction
               > Following test classes do not match naming convention to use suffix 'IT' or 'Tests':
                 \torg.acme.valid.SomeNonMatchingTest""".stripIndent()
        )

        where:
        pluginName                            | taskName                                 | sourceSetName
        "elasticsearch.internal-cluster-test" | ":internalClusterTestTestingConventions" | "internalClusterTest"
    }

    /** Stand-ins for the runner annotation and the runners, which the check looks up by name. */
    private void runnerClasses() {
        file("src/test/java/org/junit/runner/RunWith.java").text = """
            package org.junit.runner;
            import java.lang.annotation.*;
            @Retention(RetentionPolicy.RUNTIME)
            @Inherited
            public @interface RunWith {
                Class<?> value();
            }
        """.stripIndent()
        file("src/test/java/com/carrotsearch/randomizedtesting/RandomizedRunner.java").text = """
            package com.carrotsearch.randomizedtesting;
            public class RandomizedRunner {}
        """.stripIndent()
        file("src/test/java/org/elasticsearch/test/junit/runner/ESRandomizedRunner.java").text = """
            package org.elasticsearch.test.junit.runner;
            public class ESRandomizedRunner {}
        """.stripIndent()
    }

    private void runWithClazz(String className, String runner, boolean suppressReproduceLine = true) {
        int lastDot = className.lastIndexOf('.')
        File clazzFile = file("src/test/java/${className.replace('.', '/')}.java")
        clazzFile.parentFile.mkdirs()
        // The nested annotation of the generated LuceneTestCase is referred to by its binary name, see LocalRepositoryFixture
        String suppress = suppressReproduceLine ? "@org.apache.lucene.tests.util.LuceneTestCase\$SuppressReproduceLine" : ""
        clazzFile.text = """
            package ${className.substring(0, lastDot)};
            ${suppress}
            @org.junit.runner.RunWith(${runner}.class)
            public class ${className.substring(lastDot + 1)} extends org.apache.lucene.tests.util.LuceneTestCase {
                public void testMe() {}
            }
        """.stripIndent()
    }

    private void simpleJavaBuild() {
        buildFile << """
        apply plugin:'java'

        dependencies {
            testImplementation "org.apache.lucene:tests.util:1.0"
            testImplementation "org.junit:junit:4.42"
        }
        """
    }
}
