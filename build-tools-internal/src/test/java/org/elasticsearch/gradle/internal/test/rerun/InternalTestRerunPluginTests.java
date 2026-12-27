/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.test.rerun;

import org.gradle.api.logging.Logger;
import org.gradle.api.logging.Logging;
import org.junit.Test;

import java.util.List;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;

public class InternalTestRerunPluginTests {

    private final Logger logger = Logging.getLogger(InternalTestRerunPluginTests.class);

    @Test
    public void testReferencesAreWrittenAsTheyAre() {
        List<String> lines = InternalTestRerunPlugin.excludedTestLines(
            List.of("org.es.FooTest#testBar", "org.es.ClientYamlTestSuiteIT#test {yaml=analysis-common/30_tokenizers/letter}"),
            logger
        );

        assertThat(lines, contains("org.es.FooTest#testBar", "org.es.ClientYamlTestSuiteIT#test {yaml=analysis-common/30_tokenizers/letter}"));
    }

    @Test
    public void testDuplicateReferencesCollapse() {
        List<String> lines = InternalTestRerunPlugin.excludedTestLines(List.of("org.es.FooTest#testBar", "org.es.FooTest#testBar"), logger);

        assertThat(lines, contains("org.es.FooTest#testBar"));
    }

    @Test
    public void testMalformedReferencesAreSkipped() {
        List<String> lines = InternalTestRerunPlugin.excludedTestLines(
            List.of("org.es.FooTest", "#testBar", "org.es.FooTest#", "org.es.FooTest#testBar"),
            logger
        );

        assertThat(lines, contains("org.es.FooTest#testBar"));
    }

    /** The test JVM reads one reference per line, so one that spans lines would exclude the wrong tests. */
    @Test
    public void testReferencesSpanningLinesAreSkipped() {
        List<String> lines = InternalTestRerunPlugin.excludedTestLines(
            List.of("org.es.FooTest#test {p=a\nb}", "org.es.FooTest#test {p=a\rb}", "org.es.FooTest#testBar"),
            logger
        );

        assertThat(lines, contains("org.es.FooTest#testBar"));
    }

    @Test
    public void testEmptyInputYieldsNoLines() {
        assertThat(InternalTestRerunPlugin.excludedTestLines(List.of(), logger), empty());
    }

    @Test
    public void testClassFilePatternOfASuite() {
        assertThat(InternalTestRerunPlugin.classFilePattern("org.es.FooTests"), equalTo("org/es/FooTests.class"));
        assertThat(InternalTestRerunPlugin.classFilePattern("org.es.Outer$InnerTests"), equalTo("org/es/Outer$InnerTests.class"));
    }
}
