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
import org.gradle.api.GradleException
import org.gradle.api.Plugin
import org.gradle.api.Project
import org.junit.Rule
import org.junit.rules.TemporaryFolder

class DependenciesReportTaskTests extends AbstractProjectBuilderPluginSpec {

    @Rule
    TemporaryFolder tmp = new TemporaryFolder()

    @Override
    Class<? extends Plugin> getPluginClassUnderTest() {
        return DependenciesReportPlugin.class
    }

    def "concatenates files, removes duplicate lines and appends additional lines after a header"() {
        given:
        Project project = buildProject("p")
        File a = csv("a.csv", (1..60).collect { "dep$it,1" })
        File b = csv("b.csv", (50..110).collect { "dep$it,1" })
        File target = new File(tmp.root, "out/report.csv")
        def task = reportTask(project, [a, b], target)

        when:
        task.generate()

        then:
        List<String> lines = target.readLines()
        lines.first() == "header"
        lines.subList(1, 111) == (1..110).collect { "dep$it,1" }
        lines.subList(111, lines.size()) == ["extra1", "extra2"]
    }

    def "fails on a suspiciously low number of dependencies"() {
        given:
        Project project = buildProject("p")
        def task = reportTask(project, [csv("a.csv", ["dep1,1"])], new File(tmp.root, "report.csv"))

        when:
        task.generate()

        then:
        def e = thrown(GradleException)
        e.message.contains("Suspiciously low number of dependencies")
    }

    private DependenciesReportTask reportTask(Project project, List<File> files, File target) {
        // an empty configuration yields a real, failure-free lenient artifact collection
        def configuration = project.configurations.create("infos")
        def artifacts = configuration.incoming.artifactView { it.lenient = true }.artifacts
        def task = project.tasks.create("report", DependenciesReportTask)
        task.files.from(files)
        task.dependencyInfoArtifacts.set(artifacts)
        task.headerLine.set("header")
        task.additionalLines.addAll("extra1", "extra2")
        task.target.set(target)
        return task
    }

    private File csv(String name, List<String> lines) {
        File f = new File(tmp.root, name)
        f.text = lines.join("\n") + "\n"
        return f
    }
}
