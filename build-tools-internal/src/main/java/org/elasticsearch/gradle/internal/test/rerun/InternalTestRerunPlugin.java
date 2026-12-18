/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.test.rerun;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.elasticsearch.gradle.internal.test.rerun.model.FailedTestsReport;
import org.gradle.api.Action;
import org.gradle.api.Plugin;
import org.gradle.api.Project;
import org.gradle.api.Task;
import org.gradle.api.file.RegularFileProperty;
import org.gradle.api.logging.Logger;
import org.gradle.api.provider.Provider;
import org.gradle.api.services.BuildService;
import org.gradle.api.services.BuildServiceParameters;
import org.gradle.api.tasks.Internal;
import org.gradle.api.tasks.testing.Test;
import org.gradle.process.CommandLineArgumentProvider;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Gradle plugin that implements smart test retries by skipping test tasks and
 * individual tests that succeeded in previous build attempts.
 * <p>
 * When a Buildkite job is retried, the pre-command hook produces a
 * {@code .failed-test-history.json} file listing tasks and individual tests that
 * completed successfully. This plugin reads that file and:
 * <ul>
 *   <li>Skips entire test tasks listed in {@code successfulTasks}</li>
 *   <li>Excludes individual passing tests listed in {@code successfulTests}
 *       from partially-failed tasks, unless the project disabled that via
 *       {@link SmartRetryExtension#getPruneIndividualTests()}</li>
 *   <li>Runs everything else normally</li>
 * </ul>
 * If no history file exists, all tests run normally.
 * <p>
 * Successful suites and tests are not excluded with Gradle test filter patterns: Gradle matches every test it finds against every
 * pattern with a regular expression, and with the tens of thousands a large failed task has, a retry spent far longer filtering than
 * running tests. Suites are left out of the class files Gradle scans instead, and tests are listed in a file that
 * {@code ESRandomizedRunner} reads, see {@link #EXCLUDED_TESTS_PROPERTY}.
 */
public abstract class InternalTestRerunPlugin implements Plugin<Project> {

    public static final String FAILED_TEST_HISTORY_FILENAME = ".failed-test-history.json";

    /**
     * The system property that names the file of the tests the test JVM does not run again, one {@code Class#test name} per line. Read
     * by {@code RetryExclusions} of {@code :test:vintage-randomized-runner}, so tests run by another runner run again.
     */
    static final String EXCLUDED_TESTS_PROPERTY = "tests.smartRetry.excludedTests";

    // Guard against OOM: the entire file is read into memory and held for the whole build in the long-lived Gradle daemon.
    private static final long MAX_JSON_FILE_SIZE = 100 * 1024 * 1024;

    @Override
    public void apply(Project project) {
        File settingsRoot = project.getLayout().getSettingsDirectory().getAsFile();

        SmartRetryExtension extension = project.getExtensions().create("smartRetry", SmartRetryExtension.class);
        extension.getPruneIndividualTests().convention(true);

        Provider<RetryTestsBuildService> retryTestsProvider = project.getGradle()
            .getSharedServices()
            .registerIfAbsent("retryTests", RetryTestsBuildService.class, spec -> {
                spec.getParameters().getInfoPath().set(settingsRoot);
            });
        project.getTasks().withType(Test.class).configureEach(task -> configureTestTask(task, retryTestsProvider, extension));
    }

    private static void configureTestTask(
        Test test,
        Provider<RetryTestsBuildService> testsBuildServiceProvider,
        SmartRetryExtension extension
    ) {
        FailedTestsReport report = testsBuildServiceProvider.get().getReport();
        if (report == null) {
            test.getLogger().info("No failed test history found, running all tests");
            return;
        }

        if (test.getPath().endsWith("remote-cluster") || test.getPath().endsWith("mixed-cluster")) {
            test.getLogger().lifecycle("Smart retry: running all tests for {} (multi-cluster task, never skipped)", test.getPath());
            return;
        }

        if (testsBuildServiceProvider.get().wasTaskSuccessful(test.getPath())) {
            test.getLogger().lifecycle("Smart retry: skipping {} (succeeded in previous run)", test.getPath());
            test.onlyIf("Skipped by smart retry - succeeded in previous run", element -> false);
            return;
        }

        List<String> suitesToExclude = testsBuildServiceProvider.get().getSuccessfulSuitesForTask(test.getPath());
        List<String> testsToExclude = testsBuildServiceProvider.get().getSuccessfulTestsForTask(test.getPath());
        if (suitesToExclude.isEmpty() && testsToExclude.isEmpty()) {
            test.getLogger().lifecycle("Smart retry: running all tests for {} (not confirmed successful in previous run)", test.getPath());
            return;
        }

        if (extension.getPruneIndividualTests().get() == false && testsToExclude.isEmpty() == false) {
            int rerunTestCount = testsToExclude.size();
            testsToExclude = List.of();
            if (suitesToExclude.isEmpty()) {
                test.getLogger()
                    .lifecycle(
                        "Smart retry: rerunning {} successful tests in {} (project opted out of individual test pruning)",
                        rerunTestCount,
                        test.getPath()
                    );
                return;
            }
            test.getLogger()
                .lifecycle(
                    "Smart retry: excluding {} successful suites from {} and rerunning {} successful tests "
                        + "(project opted out of individual test pruning)",
                    suitesToExclude.size(),
                    test.getPath(),
                    rerunTestCount
                );
        } else {
            test.getLogger()
                .lifecycle(
                    "Smart retry: excluding {} successful suites and {} successful tests from {} (rerunning failures)",
                    suitesToExclude.size(),
                    testsToExclude.size(),
                    test.getPath()
                );
        }

        for (String className : suitesToExclude) {
            test.exclude(classFilePattern(className));
        }
        List<String> excludedTests = excludedTestLines(testsToExclude, test.getLogger());
        if (excludedTests.isEmpty() == false) {
            File file = new File(
                test.getProject().getLayout().getBuildDirectory().get().getAsFile(),
                "smart-retry/" + test.getName() + "-excluded-tests.txt"
            );
            // The list is a task input but the file's path is not, so that the build cache does not depend on where the checkout is.
            // getInputs() is called through Task: on Test it is AbstractTask's override returning Gradle's internal TaskInputsInternal.
            Task task = test;
            task.getInputs().property("smartRetryExcludedTests", excludedTests);
            test.doFirst(new WriteExcludedTests(file, excludedTests));
            test.getJvmArgumentProviders().add(new ExcludedTestsArgument(file));
        }
    }

    /** The Ant pattern of the class file of a suite, for the class files Gradle scans for tests to leave it out. */
    static String classFilePattern(String className) {
        return className.replace('.', '/') + ".class";
    }

    /**
     * The {@code Class#test name} references the test JVM is to read, one per line. References that are malformed or cannot be written on
     * one line are left out, so those tests run again.
     */
    static List<String> excludedTestLines(List<String> testRefs, Logger logger) {
        Set<String> lines = new LinkedHashSet<>();
        for (String testRef : testRefs) {
            int hashIdx = testRef.indexOf('#');
            if (hashIdx <= 0 || hashIdx == testRef.length() - 1 || testRef.indexOf('\n') >= 0 || testRef.indexOf('\r') >= 0) {
                logger.warn("Skipping malformed test reference in smart retry: {}", testRef);
                continue;
            }
            lines.add(testRef);
        }
        return new ArrayList<>(lines);
    }

    /** Writes the tests to exclude when the task runs, as the build directory may be cleaned after it is configured. */
    private static final class WriteExcludedTests implements Action<Task> {
        private final File file;
        private final List<String> lines;

        WriteExcludedTests(File file, List<String> lines) {
            this.file = file;
            this.lines = lines;
        }

        @Override
        public void execute(Task task) {
            try {
                Files.createDirectories(file.getParentFile().toPath());
                Files.write(file.toPath(), lines, StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to write the tests to exclude from a retry to " + file, e);
            }
        }
    }

    private static final class ExcludedTestsArgument implements CommandLineArgumentProvider {
        private final File file;

        ExcludedTestsArgument(File file) {
            this.file = file;
        }

        @Internal
        public File getFile() {
            return file;
        }

        @Override
        public Iterable<String> asArguments() {
            return List.of("-D" + EXCLUDED_TESTS_PROPERTY + "=" + file.getAbsolutePath());
        }
    }

    public abstract static class RetryTestsBuildService implements BuildService<RetryTestsBuildService.Params> {

        private final FailedTestsReport report;
        private final Set<String> successfulTasks;
        private final Map<String, List<String>> successfulSuites;
        private final Map<String, List<String>> successfulTests;

        interface Params extends BuildServiceParameters {
            RegularFileProperty getInfoPath();
        }

        public RetryTestsBuildService() {
            File failedTestsJsonFile = new File(getParameters().getInfoPath().getAsFile().get(), FAILED_TEST_HISTORY_FILENAME);
            if (failedTestsJsonFile.exists()) {
                long fileSize = failedTestsJsonFile.length();
                if (fileSize > MAX_JSON_FILE_SIZE) {
                    throw new RuntimeException(
                        String.format("Failed test history file too large: %d bytes (max: %d bytes)", fileSize, MAX_JSON_FILE_SIZE)
                    );
                }

                try {
                    ObjectMapper objectMapper = new ObjectMapper();
                    objectMapper.configure(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, true);
                    this.report = objectMapper.readValue(failedTestsJsonFile, FailedTestsReport.class);
                    this.successfulTasks = new HashSet<>(this.report.successfulTasks());
                    this.successfulSuites = this.report.successfulSuites();
                    this.successfulTests = this.report.successfulTests();
                } catch (IOException e) {
                    throw new RuntimeException(String.format("Failed to parse %s", FAILED_TEST_HISTORY_FILENAME), e);
                }
            } else {
                this.report = null;
                this.successfulTasks = Set.of();
                this.successfulSuites = Map.of();
                this.successfulTests = Map.of();
            }
        }

        public FailedTestsReport getReport() {
            return report;
        }

        public boolean wasTaskSuccessful(String taskPath) {
            return successfulTasks.contains(taskPath);
        }

        public List<String> getSuccessfulSuitesForTask(String taskPath) {
            return successfulSuites.getOrDefault(taskPath, Collections.emptyList());
        }

        public List<String> getSuccessfulTestsForTask(String taskPath) {
            return successfulTests.getOrDefault(taskPath, Collections.emptyList());
        }
    }
}
