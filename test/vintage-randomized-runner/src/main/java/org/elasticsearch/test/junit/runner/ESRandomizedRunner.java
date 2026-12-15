/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.test.junit.runner;

import com.carrotsearch.randomizedtesting.RandomizedRunner;

import org.elasticsearch.test.junit.listener.ReproduceInfoPrinter;
import org.junit.runner.Description;
import org.junit.runner.Result;
import org.junit.runner.Runner;
import org.junit.runner.manipulation.Filter;
import org.junit.runner.manipulation.Filterable;
import org.junit.runner.manipulation.NoTestsRemainException;
import org.junit.runner.notification.Failure;
import org.junit.runner.notification.RunListener;
import org.junit.runner.notification.RunNotifier;
import org.junit.runner.notification.StoppedByUserException;
import org.junit.runners.model.InitializationError;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A {@link RandomizedRunner} wrapper that makes filters applied by the JUnit Vintage engine exact for parameterized tests.
 * <p>
 * {@link RandomizedRunner#filter} keeps a test as soon as the filter accepts <em>either</em> its full description
 * (e.g. {@code testFoo {p=b}}) <em>or</em> a simplified description that only carries the method name ({@code testFoo}).
 * The Gradle JUnit 4 integration compensates for that: a mute or retry exclusion of one parameterized test is expressed as two
 * patterns, one per description. The Vintage engine does not: when tests are removed from its descriptor tree (which is how
 * Gradle's {@code --tests} and {@code excludeTestsMatching} take effect on the JUnit Platform) it answers "run" for the
 * simplified description for as long as any sibling variant is still in the tree, so a removed variant is run anyway.
 * <p>
 * For filters built by Vintage this runner therefore evaluates the filter once per real test description and only lets the
 * accepted ones through. Vintage removes tests one at a time, with a filter for each, so the filters are applied to the tests that
 * remain, and the result is passed to {@link RandomizedRunner} once, when the runner is next used.
 * <p>
 * The description is also flattened to the suite and its tests, dropping the per-method suites {@link RandomizedRunner} adds. It runs
 * tests in random order, so with those suites the Vintage engine keeps one per method in progress at once, and on every test start it
 * copies and scans all their children: quadratic in the number of tests, which made suites with tens of thousands of tests time out.
 * <p>
 * Every suite gets a {@link ReproduceInfoPrinter}, which prints how to reproduce a failed test.
 * <p>
 * When CI retries a build, the tests that passed in the previous attempt are removed before the Vintage engine sees the suite; see
 * {@link RetryExclusions}.
 */
public final class ESRandomizedRunner extends Runner implements Filterable {

    private static final String VINTAGE_ENGINE_PACKAGE = "org.junit.vintage.engine.";

    /**
     * The simple name of the filter the Vintage engine builds for each test it removes from its descriptor tree. It rejects exactly
     * one description, which is what lets {@link #filter} stop at the first test it rejects. Vintage applies one per removed test, so
     * looking at every test for each of them is quadratic in the size of the suite. {@code ESRandomizedRunnerTests} checks both the
     * name and the behavior against the Vintage engine on the classpath, so an upgrade that changes either fails there.
     */
    static final String EXCLUDE_DESCRIPTION_FILTER_NAME = "ExcludeDescriptionFilter";

    private final Class<?> suiteClass;
    private final String vintageFilterClassNamePrefix;
    private final Description unfilteredDescription;

    // The runner the filters were applied to, {@code null} if no one applied.
    private RandomizedRunner filtered;
    // The tests of filtered that the Vintage filters and the retry exclusions accepted, while filtered has not been filtered to them yet:
    // {@code null} once it has been, or if neither applied. When no tests remain filtered already threw, and this stays empty.
    private AcceptedTests accepted;
    // How many times filtered was filtered with what accepted holds
    private int acceptedApplications;

    @SuppressWarnings("unused") // main Runner constructor
    public ESRandomizedRunner(Class<?> suiteClass) throws InitializationError {
        this(suiteClass, VINTAGE_ENGINE_PACKAGE);
    }

    // visible for testing
    ESRandomizedRunner(Class<?> suiteClass, String vintageFilterClassNamePrefix) throws InitializationError {
        this(suiteClass, vintageFilterClassNamePrefix, RetryExclusions.fromSystemProperty());
    }

    // visible for testing
    ESRandomizedRunner(Class<?> suiteClass, String vintageFilterClassNamePrefix, RetryExclusions retryExclusions)
        throws InitializationError {
        this.suiteClass = suiteClass;
        this.vintageFilterClassNamePrefix = vintageFilterClassNamePrefix;
        RandomizedRunner runner = new RandomizedRunner(suiteClass);
        this.unfilteredDescription = flatten(runner.getDescription());
        excludeTestsThatPassedBeforeARetry(runner, retryExclusions.forClass(suiteClass.getName()));
    }

    /**
     * Removes the tests that passed before a retry the same way as the Vintage filters do, so that they are applied together. When all
     * of them passed the suite failed outside of them, in a {@code @BeforeClass} or {@code @AfterClass} say, and they all run again.
     */
    private void excludeTestsThatPassedBeforeARetry(RandomizedRunner runner, Set<String> passedTestNames) {
        if (passedTestNames.isEmpty()) {
            return;
        }
        AcceptedTests notPassed = new AcceptedTests(runner.getDescription());
        int removed = notPassed.removeAllNamed(passedTestNames);
        if (removed == 0 || notPassed.isEmpty()) {
            return;
        }
        notPassed.recordFilterDescription(removed + " tests that passed before a retry");
        filtered = runner;
        accepted = notPassed;
    }

    @Override
    public Description getDescription() {
        if (filtered == null) {
            return unfilteredDescription;
        }
        if (accepted != null) {
            // Without filtering RandomizedRunner, which the Vintage engine may ask for the description between its filters
            return accepted.description();
        }
        return flatten(filtered.getDescription());
    }

    private static Description flatten(Description suite) {
        Description flat = suite.childlessCopy();
        addLeaves(suite, flat);
        return flat;
    }

    private static void addLeaves(Description description, Description flat) {
        for (Description child : description.getChildren()) {
            if (child.isTest()) {
                if (child.getMethodName() != null) {
                    flat.addChild(expose(child));
                }
            } else {
                addLeaves(child, flat);
            }
        }
    }

    @Override
    public void run(RunNotifier actualNotifier) {
        ExposingNotifier notifier = new ExposingNotifier(actualNotifier);
        // On the notifier of RandomizedRunner, so that it sees the descriptions with the seeds of the iterations.
        notifier.addListener(new ReproduceInfoPrinter());
        if (filtered != null) {
            applyAcceptedIfAnyRemain();
            filtered.run(notifier);
        } else {
            newRunner().run(notifier);
        }
    }

    /**
     * The notifier {@link RandomizedRunner} fires its events on. The actual notifier is called directly, and first, instead of through
     * a listener, so that what it throws gets to {@link RandomizedRunner} as it would without this wrapper. A listener of
     * a {@link RunNotifier} has its exceptions turned into a failure, and the Vintage engine cancels a run by throwing
     * {@link StoppedByUserException} from {@code fireTestStarted}. Being first also keeps the listeners from hearing about a test that
     * was canceled before it started.
     * <p>
     * Every {@code fire*()} method of {@link RunNotifier} is overridden, even though {@link RandomizedRunner} only fires the
     * events of tests (started, finished, failed, assumption failed and ignored).
     */
    private static final class ExposingNotifier extends RunNotifier {

        private final RunNotifier actual;

        ExposingNotifier(RunNotifier actual) {
            this.actual = actual;
            // First, as the listeners of the actual notifier are told before the ones RandomizedRunner adds to its own
            super.addFirstListener(new TestMechanismFailureForwarder());
        }

        /**
         * A {@link RunNotifier} turns an exception thrown by a listener, such as one of the test class, into a failure of
         * {@link Description#TEST_MECHANISM}, and tells the listeners that did not throw about it once all of them have been told about
         * the event that caused it. It is told to the listeners of this notifier only, though, and the ones that report it to the
         * Vintage engine, which turns it into a failing test, are the listeners of the actual notifier. This listener, which does not
         * throw, hears of it with the others and passes it on.
         * <p>
         * It is the only way these failures get to the actual notifier, including when {@link RandomizedRunner} fires one itself.
         */
        private final class TestMechanismFailureForwarder extends RunListener {
            @Override
            public void testFailure(Failure failure) {
                if (failure.getDescription() == Description.TEST_MECHANISM) {
                    actual.fireTestFailure(failure);
                }
            }
        }

        @Override
        public void fireTestRunStarted(Description description) {
            actual.fireTestRunStarted(description);
            super.fireTestRunStarted(description);
        }

        @Override
        public void fireTestRunFinished(Result result) {
            actual.fireTestRunFinished(result);
            super.fireTestRunFinished(result);
        }

        @Override
        public void fireTestSuiteStarted(Description description) {
            actual.fireTestSuiteStarted(exposeIfTest(description));
            super.fireTestSuiteStarted(description);
        }

        @Override
        public void fireTestSuiteFinished(Description description) {
            actual.fireTestSuiteFinished(exposeIfTest(description));
            super.fireTestSuiteFinished(description);
        }

        @Override
        public void fireTestStarted(Description description) throws StoppedByUserException {
            actual.fireTestStarted(exposeIfTest(description));
            super.fireTestStarted(description);
        }

        @Override
        public void fireTestFinished(Description description) {
            actual.fireTestFinished(exposeIfTest(description));
            super.fireTestFinished(description);
        }

        @Override
        public void fireTestFailure(Failure failure) {
            // The failures of the test mechanism are passed on by the TestMechanismFailureForwarder
            if (failure.getDescription() != Description.TEST_MECHANISM) {
                actual.fireTestFailure(new Failure(exposeIfTest(failure.getDescription()), failure.getException()));
            }
            super.fireTestFailure(failure);
        }

        @Override
        public void fireTestAssumptionFailed(Failure failure) {
            actual.fireTestAssumptionFailed(new Failure(exposeIfTest(failure.getDescription()), failure.getException()));
            super.fireTestAssumptionFailed(failure);
        }

        @Override
        public void fireTestIgnored(Description description) {
            actual.fireTestIgnored(exposeIfTest(description));
            super.fireTestIgnored(description);
        }

        @Override
        public void pleaseStop() {
            actual.pleaseStop();
            super.pleaseStop();
        }
    }

    @Override
    public void filter(Filter filter) throws NoTestsRemainException {
        if (filtered == null) {
            filtered = newRunner();
        }
        if (filter.getClass().getName().startsWith(vintageFilterClassNamePrefix) == false) {
            applyAccepted();
            filtered.filter(filter);
            return;
        }
        if (accepted == null) {
            accepted = new AcceptedTests(filtered.getDescription());
        }
        accepted.recordFilterDescription(filter.describe());
        if (filter.getClass().getSimpleName().equals(EXCLUDE_DESCRIPTION_FILTER_NAME)) {
            accepted.removeTheOneRejectedBy(filter);
        } else {
            accepted.removeAllRejectedBy(filter);
        }
        if (accepted.isEmpty()) {
            applyAccepted();
        }
    }

    /**
     * Lets only the {@link #accepted} tests through {@link #filtered}. Filtering {@link RandomizedRunner} goes through all of its tests,
     * so it is done once for all the filters applied since the last time, when the runner is next used, rather than once per filter.
     */
    private void applyAccepted() throws NoTestsRemainException {
        if (accepted == null) {
            return;
        }
        acceptedApplications++;
        Set<Description> acceptedTests = accepted.originalTests();
        String describe = accepted.describeFilters();
        Filter vintageFilter = new Filter() {
            @Override
            public boolean shouldRun(Description description) {
                // The simplified (method name only) descriptions RandomizedRunner also asks about are not leaves of the
                // description tree for parameterized tests, so they are never accepted here.
                return acceptedTests.contains(description);
            }

            @Override
            public String describe() {
                return describe;
            }
        };
        // When it throws, no tests remain and accepted stays as it is: empty, and what getDescription() gives
        filtered.filter(vintageFilter);
        accepted = null;
    }

    /**
     * Applies what the Vintage filters left before the runner is used. When no tests remain the filter that removed the last one
     * already applied them, and threw.
     */
    private void applyAcceptedIfAnyRemain() {
        if (accepted == null || accepted.isEmpty()) {
            return;
        }
        try {
            applyAccepted();
        } catch (NoTestsRemainException e) {
            // Unreachable: the accepted tests are descriptions RandomizedRunner gave, and it keeps every test the filter accepts
            throw new AssertionError("RandomizedRunner removed the tests the Vintage filters accepted", e);
        }
    }

    // visible for testing
    int acceptedApplications() {
        return acceptedApplications;
    }

    private RandomizedRunner newRunner() {
        try {
            return new RandomizedRunner(suiteClass);
        } catch (InitializationError e) {
            throw new AssertionError(e);
        }
    }

    /**
     * The tests of {@link #filtered} that the Vintage filters applied so far accepted, as the descriptions {@link RandomizedRunner}
     * has for them and as the Vintage engine sees them.
     */
    private static final class AcceptedTests {
        // RandomizedRunner is filtered with its own descriptions of the tests; the Vintage engine, the notifier and its listeners see
        // the exposed ones. Index i of both lists is the same test.
        private final List<Description> originalTests = new ArrayList<>();
        private final List<Description> exposed = new ArrayList<>();
        private final Map<Description, List<Integer>> indicesByExposed = new HashMap<>();
        private final BitSet remaining = new BitSet();
        private final Description suite;
        // Where to start looking for the test that the next filter rejects
        private int next;
        private int filters;
        private String lastFilter;

        AcceptedTests(Description description) {
            suite = description.childlessCopy();
            collect(description);
            remaining.set(0, originalTests.size());
        }

        private void collect(Description description) {
            if (description.isTest()) {
                if (description.getMethodName() != null) {
                    Description exposedTest = expose(description);
                    indicesByExposed.computeIfAbsent(exposedTest, k -> new ArrayList<>()).add(originalTests.size());
                    originalTests.add(description);
                    exposed.add(exposedTest);
                }
            } else {
                for (Description child : description.getChildren()) {
                    collect(child);
                }
            }
        }

        /** Removes the tests with one of the names, as Gradle reports them, and says how many it removed. */
        int removeAllNamed(Set<String> names) {
            int removed = 0;
            for (int i = remaining.nextSetBit(0); i >= 0; i = remaining.nextSetBit(i + 1)) {
                if (names.contains(exposed.get(i).getMethodName())) {
                    remaining.clear(i);
                    removed++;
                }
            }
            return removed;
        }

        void removeAllRejectedBy(Filter filter) {
            for (int i = remaining.nextSetBit(0); i >= 0; i = remaining.nextSetBit(i + 1)) {
                if (filter.shouldRun(exposed.get(i)) == false) {
                    remaining.clear(i);
                }
            }
        }

        /**
         * For a filter that rejects one description and nothing else: the search stops at the first test it rejects, and every test
         * with that description is removed. The Vintage engine removes tests in the order of the description, so starting where the
         * previous search stopped usually finds it right away.
         */
        void removeTheOneRejectedBy(Filter filter) {
            int size = originalTests.size();
            for (int searched = 0; searched < size; searched++) {
                int i = (next + searched) % size;
                if (remaining.get(i) && filter.shouldRun(exposed.get(i)) == false) {
                    for (int same : indicesByExposed.get(exposed.get(i))) {
                        remaining.clear(same);
                    }
                    next = (i + 1) % size;
                    return;
                }
            }
        }

        boolean isEmpty() {
            return remaining.isEmpty();
        }

        void recordFilterDescription(String description) {
            filters++;
            lastFilter = description;
        }

        /** What the filters applied describe, without listing the thousands Vintage applies to exclude a large suite. */
        String describeFilters() {
            return filters == 1 ? lastFilter : lastFilter + " and " + (filters - 1) + " more filters";
        }

        /** The same description {@link #flatten} gives for {@link RandomizedRunner} filtered to the remaining tests. */
        Description description() {
            Description flat = suite.childlessCopy();
            for (int i = remaining.nextSetBit(0); i >= 0; i = remaining.nextSetBit(i + 1)) {
                flat.addChild(exposed.get(i));
            }
            return flat;
        }

        Set<Description> originalTests() {
            Set<Description> result = new HashSet<>();
            for (int i = remaining.nextSetBit(0); i >= 0; i = remaining.nextSetBit(i + 1)) {
                result.add(originalTests.get(i));
            }
            return result;
        }
    }

    private static Description exposeIfTest(Description description) {
        return description.isTest() && description.getMethodName() != null ? expose(description) : description;
    }

    /**
     * The description of a test as seen by the JUnit Platform. With {@code tests.iters} {@link RandomizedRunner} puts the seed of each
     * iteration in the name of the test ({@code testFoo {p=b seed=[X:Y]}}), so Gradle's {@code --tests Class.method} would not match any
     * of them. The seed is moved to the description, which is a part of Vintage UniqueId -- it is what tells the iterations apart when they
     * are filtered.
     * <p>
     * The description is made from the class name, so it has none of the annotations of the test method that the one
     * {@link RandomizedRunner} creates from the class has. Nothing in the Vintage engine or Gradle reads them today.
     */
    private static Description expose(Description test) {
        String name = IterationSeeds.withoutSeed(test.getMethodName());
        if (name.equals(test.getMethodName())) {
            return test;
        }
        return Description.createTestDescription(test.getClassName(), name, test.getDisplayName());
    }
}
