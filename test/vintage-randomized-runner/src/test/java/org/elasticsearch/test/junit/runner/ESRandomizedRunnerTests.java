/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.test.junit.runner;

import com.carrotsearch.randomizedtesting.JUnit3MethodProvider;
import com.carrotsearch.randomizedtesting.RandomizedRunner;
import com.carrotsearch.randomizedtesting.RandomizedTest;
import com.carrotsearch.randomizedtesting.annotations.Listeners;
import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import com.carrotsearch.randomizedtesting.annotations.TestMethodProviders;

import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.test.junit.listener.ReproduceInfoPrinter;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.runner.Description;
import org.junit.runner.Runner;
import org.junit.runner.manipulation.Filter;
import org.junit.runner.manipulation.NoTestsRemainException;
import org.junit.runner.notification.Failure;
import org.junit.runner.notification.RunListener;
import org.junit.runner.notification.RunNotifier;
import org.junit.runner.notification.StoppedByUserException;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Constructor;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.carrotsearch.randomizedtesting.SysGlobals.SYSPROP_TESTCLASS;
import static com.carrotsearch.randomizedtesting.SysGlobals.SYSPROP_TESTMETHOD;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests how {@link ESRandomizedRunner} applies filters, by looking at the descriptions that remain after filtering a runner for a
 * fixture class: {@link RandomizedRunner#filter} prunes them, so nothing has to be run.
 */
@TestMethodProviders({ JUnit3MethodProvider.class })
public class ESRandomizedRunnerTests extends RandomizedTest {

    private static final String VINTAGE_LIKE_FILTER_PREFIX = ESRandomizedRunnerTests.class.getName() + "$VintageLike";

    /** The seed {@code tests.iters} adds to names: {@code testOne {p=a seed=[X:Y]}}, or {@code testOne {seed=[X:Y]}} without variants. */
    private static final Pattern SEED_IN_NAME = Pattern.compile(" ?seed=\\[[^\\]]*\\]");

    /**
     * Two methods with two variants each: {@link RandomizedRunner} creates a description per variant. The methods are found by their
     * name, as they are in {@code ESTestCase}.
     */
    @TestMethodProviders({ JUnit3MethodProvider.class })
    public static class ParameterizedFixture {

        public ParameterizedFixture(@Name("p") String p) {}

        @ParametersFactory
        public static Iterable<Object[]> parameters() {
            return List.of(new Object[] { "a" }, new Object[] { "b" });
        }

        public void testOne() {}

        public void testTwo() {}
    }

    @TestMethodProviders({ JUnit3MethodProvider.class })
    public static class FailingFixture {

        public FailingFixture(@Name("p") String p) {}

        @ParametersFactory
        public static Iterable<Object[]> parameters() {
            return List.of(new Object[] { "a" }, new Object[] { "b" });
        }

        public void testPasses() {}

        public void testFails() {
            Assert.fail("expected");
        }

        public void testAssumptionFails() {
            Assume.assumeTrue(false);
        }
    }

    @TestMethodProviders({ JUnit3MethodProvider.class })
    public static class PlainFixture {

        public void testOne() {}

        public void testTwo() {}

        public void testThree() {}
    }

    /** Says "run" for every description whose method name it was not told to reject, which includes the ones without parameters. */
    private abstract static class RejectingFilter extends Filter {
        private final Set<String> rejectedMethodNames;

        RejectingFilter(String... rejectedMethodNames) {
            this.rejectedMethodNames = Set.of(rejectedMethodNames);
        }

        @Override
        public boolean shouldRun(Description description) {
            return description.getMethodName() == null || rejectedMethodNames.contains(withoutSeed(description.getMethodName())) == false;
        }

        @Override
        public String describe() {
            return "rejects " + rejectedMethodNames;
        }
    }

    /** Stands in for the filters of the Vintage engine. */
    public static final class VintageLikeFilter extends RejectingFilter {
        VintageLikeFilter(String... rejectedMethodNames) {
            super(rejectedMethodNames);
        }
    }

    /** A filter that is not recognized as one built by the Vintage engine. */
    public static final class OtherFilter extends RejectingFilter {
        OtherFilter(String... rejectedMethodNames) {
            super(rejectedMethodNames);
        }
    }

    @Before
    public void assumeFixtureRunnersAreNotFiltered() {
        Assume.assumeTrue(
            "tests.class and tests.method would also filter the runners of the fixtures",
            System.getProperty(SYSPROP_TESTCLASS()) == null && System.getProperty(SYSPROP_TESTMETHOD()) == null
        );
    }

    /**
     * Documents what {@link ESRandomizedRunner} works around: {@link RandomizedRunner} also asks the filter about a description
     * with just the method name, which a filter that only rejects one variant accepts, and keeps the variant if either is accepted.
     */
    public void testRandomizedRunnerKeepsRejectedVariantWhileASiblingIsAccepted() throws Exception {
        RandomizedRunner runner = plainRunnerWithoutIterations(ParameterizedFixture.class);

        runner.filter(new OtherFilter("testOne {p=b}"));

        assertThat(
            leafNames(runner.getDescription()),
            containsInAnyOrder("testOne {p=a}", "testOne {p=b}", "testTwo {p=a}", "testTwo {p=b}")
        );
    }

    public void testRejectedVariantIsRemoved() throws Exception {
        ESRandomizedRunner runner = parameterizedFixtureRunner();

        runner.filter(new VintageLikeFilter("testOne {p=b}"));

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testOne {p=a}", "testTwo {p=a}", "testTwo {p=b}"));
    }

    public void testRejectedVariantsOfDifferentMethodsAreRemoved() throws Exception {
        ESRandomizedRunner runner = parameterizedFixtureRunner();

        runner.filter(new VintageLikeFilter("testOne {p=b}", "testTwo {p=a}"));

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testOne {p=a}", "testTwo {p=b}"));
    }

    public void testAllVariantsOfAMethodCanBeRejected() throws Exception {
        ESRandomizedRunner runner = parameterizedFixtureRunner();

        runner.filter(new VintageLikeFilter("testOne {p=a}", "testOne {p=b}"));

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testTwo {p=a}", "testTwo {p=b}"));
    }

    public void testAcceptingEverythingKeepsEveryVariant() throws Exception {
        ESRandomizedRunner runner = parameterizedFixtureRunner();

        runner.filter(new VintageLikeFilter());

        assertThat(
            leafNames(runner.getDescription()),
            containsInAnyOrder("testOne {p=a}", "testOne {p=b}", "testTwo {p=a}", "testTwo {p=b}")
        );
    }

    public void testRejectingEverythingLeavesNoTests() throws Exception {
        ESRandomizedRunner runner = parameterizedFixtureRunner();

        try {
            runner.filter(new VintageLikeFilter("testOne {p=a}", "testOne {p=b}", "testTwo {p=a}", "testTwo {p=b}"));
            Assert.fail("expected " + NoTestsRemainException.class + " to be thrown");
        } catch (NoTestsRemainException ignored) {}
    }

    public void testRejectedTestsWithoutParametersAreRemoved() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(PlainFixture.class, VINTAGE_LIKE_FILTER_PREFIX);

        runner.filter(new VintageLikeFilter("testTwo"));

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testOne", "testThree"));
    }

    /** Only the filters of the Vintage engine are treated differently: all others behave as they do with a plain runner. */
    public void testFiltersNotBuiltByVintageAreAppliedAsRandomizedRunnerDoes() throws Exception {
        ESRandomizedRunner runner = parameterizedFixtureRunner();

        runner.filter(new OtherFilter("testOne {p=b}"));

        assertThat(
            leafNames(runner.getDescription()),
            containsInAnyOrder("testOne {p=a}", "testOne {p=b}", "testTwo {p=a}", "testTwo {p=b}")
        );
    }

    public void testFiltersNotBuiltByVintageStillRemoveTestsWithoutParameters() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(PlainFixture.class, VINTAGE_LIKE_FILTER_PREFIX);

        runner.filter(new OtherFilter("testTwo"));

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testOne", "testThree"));
    }

    /**
     * The iterations of a test are distinct descriptions, but their names do not carry the seed, so that name based filters, such as
     * Gradle's {@code --tests Class.method}, match them.
     */
    public void testIterationsAreDistinctDescriptionsWithTheSameName() throws Exception {
        Description description = withIterations(3, () -> new ESRandomizedRunner(PlainFixture.class, VINTAGE_SELECTING_FILTER_PREFIX))
            .getDescription();

        assertThat(description.getChildren().size(), equalTo(9));
        assertThat(new HashSet<>(description.getChildren()).size(), equalTo(9));
        for (Description child : description.getChildren()) {
            assertFalse(child.getMethodName(), SEED_IN_NAME.matcher(child.getMethodName()).find());
        }
    }

    /** What {@code --tests Class.method -Dtests.iters=N} does for a test without parameters. */
    public void testSelectingAMethodWorksWithIterations() throws Exception {
        ESRandomizedRunner runner = withIterations(3, () -> {
            ESRandomizedRunner r = new ESRandomizedRunner(PlainFixture.class, VINTAGE_SELECTING_FILTER_PREFIX);
            r.filter(new VintageLikeSelectingFilter("testOne"));
            return r;
        });

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testOne"));
        assertThat(runner.getDescription().getChildren().size(), equalTo(3));
    }

    /** The same for one variant of a parameterized test: the other variants of the method must not run. */
    public void testSelectingAMethodOfAParameterizedClassWorksWithIterations() throws Exception {
        ESRandomizedRunner runner = withIterations(3, () -> {
            ESRandomizedRunner r = new ESRandomizedRunner(ParameterizedFixture.class, VINTAGE_SELECTING_FILTER_PREFIX);
            r.filter(new VintageLikeSelectingFilter("testOne {p=a}"));
            return r;
        });

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testOne {p=a}"));
        assertThat(runner.getDescription().getChildren().size(), equalTo(3));
    }

    /**
     * The Vintage engine is quadratic in the number of tests under suites that are not the root, so the tests must be its direct
     * children.
     */
    public void testDescriptionIsFlat() throws Exception {
        ESRandomizedRunner runner = parameterizedFixtureRunner();

        Description description = runner.getDescription();

        assertFlatChildren(description, "testOne {p=a}", "testOne {p=b}", "testTwo {p=a}", "testTwo {p=b}");
    }

    public void testDescriptionIsFlatAfterFiltering() throws Exception {
        ESRandomizedRunner runner = parameterizedFixtureRunner();
        runner.getDescription();

        runner.filter(new VintageLikeFilter("testOne {p=b}"));

        assertFlatChildren(runner.getDescription(), "testOne {p=a}", "testTwo {p=a}", "testTwo {p=b}");
    }

    public void testFlatDescriptionKeepsTheRootOfTheOriginalOne() throws Exception {
        ESRandomizedRunner runner = parameterizedFixtureRunner();

        Description original = plainRunnerWithoutIterations(ParameterizedFixture.class).getDescription();

        assertThat(runner.getDescription(), equalTo(original));
    }

    public void testDescriptionIsRebuiltWhenNoTestsRemain() throws Exception {
        ESRandomizedRunner runner = parameterizedFixtureRunner();
        runner.getDescription();

        try {
            runner.filter(new VintageLikeFilter("testOne {p=a}", "testOne {p=b}", "testTwo {p=a}", "testTwo {p=b}"));
            Assert.fail("expected " + NoTestsRemainException.class + " to be thrown");
        } catch (NoTestsRemainException ignored) {}

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder());
    }

    /**
     * Stands in for the filter the Vintage engine builds for every test it removes from its descriptor tree, which is how Gradle's
     * {@code excludeTestsMatching} takes effect: it rejects exactly one description and remembers whether it was asked about it.
     */
    public static final class ExcludeDescriptionFilter extends Filter {
        private final Description excluded;
        private boolean successful;
        private int calls;

        ExcludeDescriptionFilter(Description excluded) {
            this.excluded = excluded;
        }

        @Override
        public boolean shouldRun(Description description) {
            calls++;
            boolean equal = excluded.equals(description);
            if (equal) {
                successful = true;
            }
            return equal == false;
        }

        @Override
        public String describe() {
            return "exclude " + excluded;
        }
    }

    private static final String VINTAGE_EXCLUDE_FILTER_PREFIX = ESRandomizedRunnerTests.class.getName() + "$ExcludeDescription";

    /** Many variants of one method, so that the cost of removing them one at a time shows. */
    @TestMethodProviders({ JUnit3MethodProvider.class })
    public static class ManyVariantsFixture {

        static final int VARIANTS = 200;

        public ManyVariantsFixture(@Name("p") int p) {}

        @ParametersFactory
        public static Iterable<Object[]> parameters() {
            List<Object[]> parameters = new ArrayList<>();
            for (int i = 0; i < VARIANTS; i++) {
                parameters.add(new Object[] { i });
            }
            return parameters;
        }

        public void testOne() {}
    }

    public void testTestsExcludedOneAtATimeAreRemoved() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(ParameterizedFixture.class, VINTAGE_EXCLUDE_FILTER_PREFIX);

        assertTrue(exclude(runner, "testOne {p=b}"));
        assertTrue(exclude(runner, "testTwo {p=a}"));

        assertFlatChildren(runner.getDescription(), "testOne {p=a}", "testTwo {p=b}");
    }

    /** Vintage removes tests in the order of the description, but nothing depends on it. */
    public void testTestsExcludedOutOfOrderAreRemoved() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(ParameterizedFixture.class, VINTAGE_EXCLUDE_FILTER_PREFIX);

        assertTrue(exclude(runner, "testTwo {p=b}"));
        assertTrue(exclude(runner, "testOne {p=a}"));
        assertTrue(exclude(runner, "testTwo {p=a}"));

        assertFlatChildren(runner.getDescription(), "testOne {p=b}");
    }

    public void testExcludingATestThatIsNotThereRemovesNothing() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(ParameterizedFixture.class, VINTAGE_EXCLUDE_FILTER_PREFIX);
        assertTrue(exclude(runner, "testOne {p=b}"));

        ExcludeDescriptionFilter again = new ExcludeDescriptionFilter(
            Description.createTestDescription(ParameterizedFixture.class, "testOne {p=b}")
        );
        filterWithoutIterations(runner, again);

        assertFalse(again.successful);
        assertFlatChildren(runner.getDescription(), "testOne {p=a}", "testTwo {p=a}", "testTwo {p=b}");
    }

    public void testTestsCanBeExcludedAfterTheDescriptionWasRead() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(ParameterizedFixture.class, VINTAGE_EXCLUDE_FILTER_PREFIX);
        assertTrue(exclude(runner, "testOne {p=b}"));
        assertFlatChildren(runner.getDescription(), "testOne {p=a}", "testTwo {p=a}", "testTwo {p=b}");

        assertTrue(exclude(runner, "testTwo {p=a}"));

        assertFlatChildren(runner.getDescription(), "testOne {p=a}", "testTwo {p=b}");
    }

    public void testExcludingTheLastTestLeavesNoTests() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(PlainFixture.class, VINTAGE_EXCLUDE_FILTER_PREFIX);
        assertTrue(exclude(runner, "testOne"));
        assertTrue(exclude(runner, "testTwo"));

        try {
            exclude(runner, "testThree");
            Assert.fail("expected " + NoTestsRemainException.class + " to be thrown");
        } catch (NoTestsRemainException ignored) {}

        assertThat(leafNames(runner.getDescription()), empty());
    }

    /** A filter that comes after the Vintage filters removed every test must not bring back the tests they removed. */
    public void testFilterAfterNoTestsRemainKeepsNoTests() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(PlainFixture.class, VINTAGE_EXCLUDE_FILTER_PREFIX);
        assertTrue(exclude(runner, "testOne"));
        assertTrue(exclude(runner, "testTwo"));
        try {
            exclude(runner, "testThree");
            Assert.fail("expected " + NoTestsRemainException.class + " to be thrown");
        } catch (NoTestsRemainException ignored) {}

        try {
            runner.filter(new OtherFilter("testOne"));
            Assert.fail("expected " + NoTestsRemainException.class + " to be thrown");
        } catch (NoTestsRemainException ignored) {}

        assertThat(leafNames(runner.getDescription()), empty());
    }

    /**
     * Smart retry and {@code --tests} exclude whole suites, which Vintage does one test at a time. Asking every filter about every
     * remaining test made that quadratic: hours for the suites with tens of thousands of tests.
     */
    public void testExcludingEveryTestOneAtATimeIsLinear() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(ManyVariantsFixture.class, VINTAGE_EXCLUDE_FILTER_PREFIX);
        List<Description> tests = new ArrayList<>(runner.getDescription().getChildren());
        assertThat(tests.size(), equalTo(ManyVariantsFixture.VARIANTS));

        int calls = 0;
        for (int i = 0; i < tests.size(); i++) {
            ExcludeDescriptionFilter filter = new ExcludeDescriptionFilter(tests.get(i));
            try {
                filterWithoutIterations(runner, filter);
            } catch (NoTestsRemainException e) {
                assertThat(i, equalTo(tests.size() - 1));
            }
            assertTrue(filter.successful);
            calls += filter.calls;
            // Reading the description in between does not filter RandomizedRunner, which goes through all of its tests
            assertThat(runner.getDescription().getChildren().size(), equalTo(tests.size() - i - 1));
        }

        assertThat("calls to the filters: " + calls, calls <= 2 * tests.size(), equalTo(true));
        // Once, by the filter that removed the last test
        assertThat(runner.acceptedApplications(), equalTo(1));
    }

    /**
     * The runner relies on the filter Vintage builds for each removed test being found by its simple name and rejecting exactly one
     * description. This checks both against the Vintage engine on the classpath, so an upgrade that changes either fails here.
     */
    @SuppressForbidden(reason = "the Vintage filter is package-private, and only the engine creates it")
    public void testVintageExcludeFilterRejectsExactlyOneDescription() throws Exception {
        Class<?> vintageFilterClass = Class.forName("org.junit.vintage.engine.descriptor.RunnerTestDescriptor$ExcludeDescriptionFilter");
        assertThat(vintageFilterClass.getSimpleName(), equalTo(ESRandomizedRunner.EXCLUDE_DESCRIPTION_FILTER_NAME));
        Constructor<?> constructor = vintageFilterClass.getDeclaredConstructor(Description.class);
        constructor.setAccessible(true);

        ESRandomizedRunner runner = runnerWithoutIterations(ParameterizedFixture.class, "org.junit.vintage.engine.");
        List<Description> tests = new ArrayList<>(runner.getDescription().getChildren());
        Description excluded = tests.get(1);
        Filter filter = (Filter) constructor.newInstance(excluded);

        for (Description test : tests) {
            assertThat(test.toString(), filter.shouldRun(test), equalTo(test.equals(excluded) == false));
        }
        assertTrue(filter.shouldRun(runner.getDescription()));
        assertTrue(filter.shouldRun(Description.createTestDescription(ParameterizedFixture.class, excluded.getMethodName() + "x")));

        filterWithoutIterations(runner, filter);
        List<Description> remaining = new ArrayList<>(tests);
        remaining.remove(excluded);
        assertThat(runner.getDescription().getChildren(), equalTo(remaining));
    }

    /** Excludes a test the way Vintage does, by its description in the tree the runner exposes, and says if the filter was used. */
    private static boolean exclude(ESRandomizedRunner runner, String methodName) throws Exception {
        Description test = runner.getDescription()
            .getChildren()
            .stream()
            .filter(d -> d.getMethodName().equals(methodName))
            .findFirst()
            .orElseThrow();
        ExcludeDescriptionFilter filter = new ExcludeDescriptionFilter(test);
        filterWithoutIterations(runner, filter);
        return filter.successful;
    }

    /**
     * The first filter creates the {@link RandomizedRunner} that is filtered, which reads {@code tests.iters}. The tests that exclude
     * the descriptions they read from the runner need it to have the iterations of the runner they were read from, also when the
     * build runs this class with {@code tests.iters}.
     */
    private static void filterWithoutIterations(ESRandomizedRunner runner, Filter filter) throws Exception {
        withIterations(1, () -> {
            runner.filter(filter);
            return null;
        });
    }

    public void testDescriptionOfTestsWithoutParametersIsFlat() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(PlainFixture.class, VINTAGE_LIKE_FILTER_PREFIX);

        assertFlatChildren(runner.getDescription(), "testOne", "testTwo", "testThree");
    }

    /** Every event {@link RandomizedRunner} fires must be about the suite or a test of the flat description the engine discovered. */
    public void testRunEventsOnlyUseDescriptionsOfTheFlatTree() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(FailingFixture.class, VINTAGE_LIKE_FILTER_PREFIX);
        Description root = runner.getDescription();
        Set<Description> known = new HashSet<>(root.getChildren());
        known.add(root);
        List<Description> fired = new ArrayList<>();
        List<Failure> failures = new ArrayList<>();
        RunNotifier notifier = new RunNotifier();
        notifier.addListener(new RunListener() {
            @Override
            public void testSuiteStarted(Description description) {
                fired.add(description);
            }

            @Override
            public void testSuiteFinished(Description description) {
                fired.add(description);
            }

            @Override
            public void testStarted(Description description) {
                fired.add(description);
            }

            @Override
            public void testFinished(Description description) {
                fired.add(description);
            }

            @Override
            public void testFailure(Failure failure) {
                fired.add(failure.getDescription());
                failures.add(failure);
            }

            @Override
            public void testAssumptionFailure(Failure failure) {
                fired.add(failure.getDescription());
            }
        });

        runWithIterations(1, runner, notifier);

        Map<String, Long> discovered = countByName(root.getChildren());
        List<Description> failed = failures.stream().map(Failure::getDescription).toList();
        assertThat(
            countByName(failed),
            equalTo(Map.of("testFails {p=a}", discovered.get("testFails {p=a}"), "testFails {p=b}", discovered.get("testFails {p=b}")))
        );
        for (Description description : fired) {
            Assert.assertTrue("unknown description " + description, known.contains(description));
        }
    }

    /** Records the descriptions of the events a runner fires, which of them are failures, and which tests were started. */
    private static class RecordedEvents extends RunListener {
        final List<Description> fired = new ArrayList<>();
        final List<Description> started = new ArrayList<>();
        final List<Description> finished = new ArrayList<>();
        final List<Description> failed = new ArrayList<>();

        @Override
        public void testSuiteStarted(Description description) {
            fired.add(description);
        }

        @Override
        public void testSuiteFinished(Description description) {
            fired.add(description);
        }

        @Override
        public void testStarted(Description description) {
            fired.add(description);
            started.add(description);
        }

        @Override
        public void testFinished(Description description) {
            fired.add(description);
            finished.add(description);
        }

        @Override
        public void testFailure(Failure failure) {
            fired.add(failure.getDescription());
            failed.add(failure.getDescription());
        }

        @Override
        public void testAssumptionFailure(Failure failure) {
            fired.add(failure.getDescription());
        }
    }

    /**
     * With {@code tests.iters} the events the runner passes on are about the tests as the platform discovered them, without the seed in
     * their names. The unique id of a description, which {@code equals} compares, keeps the seed, so what the test checks is the
     * method names, to be sure the events were translated: they are what Gradle reports.
     */
    public void testRunEventsDoNotHaveSeedsInTheirNamesWithIterations() throws Exception {
        ESRandomizedRunner runner = withIterations(3, () -> new ESRandomizedRunner(FailingFixture.class, VINTAGE_LIKE_FILTER_PREFIX));
        Description root = runner.getDescription();
        Set<Description> known = new HashSet<>(root.getChildren());
        known.add(root);
        RecordedEvents events = new RecordedEvents();
        RunNotifier notifier = new RunNotifier();
        notifier.addListener(events);

        runWithIterations(3, runner, notifier);

        // 3 methods, 2 variants each, 3 iterations
        assertThat(root.getChildren().size(), equalTo(18));
        // Vintage pairs the events with the tests it discovered by the unique id of their descriptions
        assertThat(new HashSet<>(events.started), equalTo(new HashSet<>(root.getChildren())));
        assertThat(new HashSet<>(events.finished), equalTo(new HashSet<>(root.getChildren())));
        assertThat(events.started.size(), equalTo(18));
        assertThat(events.finished.size(), equalTo(18));
        assertThat(events.failed.size(), equalTo(6));
        assertTrue(known.containsAll(events.failed));
        for (Description description : events.fired) {
            Assert.assertTrue("unknown description " + description, known.contains(description));
            if (description.getMethodName() != null) {
                assertFalse(description.getMethodName(), SEED_IN_NAME.matcher(description.getMethodName()).find());
            }
        }
        assertThat(countByName(events.failed), equalTo(Map.of("testFails {p=a}", 3L, "testFails {p=b}", 3L)));
    }

    /** Without {@code tests.iters} the descriptions are the ones of {@link RandomizedRunner}, so are the events. */
    public void testRunEventsAreNotChangedWithoutIterations() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(FailingFixture.class, VINTAGE_LIKE_FILTER_PREFIX);
        RecordedEvents events = new RecordedEvents();
        RunNotifier notifier = new RunNotifier();
        notifier.addListener(events);

        runWithIterations(1, runner, notifier);

        assertThat(events.started.size(), equalTo(6));
        assertThat(new HashSet<>(events.started), equalTo(new HashSet<>(runner.getDescription().getChildren())));
    }

    private static final AtomicInteger EXECUTED_TESTS = new AtomicInteger();

    @TestMethodProviders({ JUnit3MethodProvider.class })
    public static class CountingFixture {
        public void testOne() {
            EXECUTED_TESTS.incrementAndGet();
        }

        public void testTwo() {
            EXECUTED_TESTS.incrementAndGet();
        }

        public void testThree() {
            EXECUTED_TESTS.incrementAndGet();
        }
    }

    /** A notifier that, like the one of the Vintage engine, cancels the run by throwing from {@code fireTestStarted}. */
    private static final class CancellingNotifier extends RunNotifier {
        private final int allowedStarts;
        final List<Description> started = new ArrayList<>();

        CancellingNotifier(int allowedStarts) {
            this.allowedStarts = allowedStarts;
        }

        @Override
        public void fireTestStarted(Description description) throws StoppedByUserException {
            if (started.size() == allowedStarts) {
                throw new StoppedByUserException();
            }
            started.add(description);
            super.fireTestStarted(description);
        }
    }

    /**
     * What the actual notifier throws must reach {@link RandomizedRunner}, which stops the run because of it. Were it passed to a
     * listener, it would be turned into a failure and the tests would carry on.
     */
    public void testExceptionOfTheActualNotifierStopsTheRun() throws Exception {
        EXECUTED_TESTS.set(0);
        ESRandomizedRunner runner = withIterations(3, () -> new ESRandomizedRunner(CountingFixture.class, VINTAGE_LIKE_FILTER_PREFIX));
        CancellingNotifier notifier = new CancellingNotifier(2);

        try {
            runWithIterations(3, runner, notifier);
        } catch (StoppedByUserException ignored) {
            // may propagate out of the run, as it does out of a plain RandomizedRunner
        }

        // 3 methods and 3 iterations make 9 tests
        assertThat(notifier.started.size(), equalTo(2));
        assertThat(EXECUTED_TESTS.get(), equalTo(2));
    }

    /** The runner adds the {@link ReproduceInfoPrinter} itself, so no test class has to register it. */
    public void testReproduceLineIsPrintedOnceForEveryFailedTest() throws Exception {
        ESRandomizedRunner runner = runnerWithoutIterations(FailingFixture.class, VINTAGE_LIKE_FILTER_PREFIX);

        String printed = captureStandardError(() -> runWithIterations(1, runner, new RunNotifier()));

        // testFails has two variants
        assertThat(countOccurrences(printed, "REPRODUCE WITH:"), equalTo(2));
        assertThat(printed, containsString("--tests \"" + FailingFixture.class.getName() + ".testFails {p=a}\""));
        assertThat(printed, containsString("--tests \"" + FailingFixture.class.getName() + ".testFails {p=b}\""));
    }

    /** With {@code tests.iters} the line of a failed iteration has the seed of the iteration, and a name that Gradle can select. */
    public void testReproduceLineOfAnIterationHasItsSeed() throws Exception {
        ESRandomizedRunner runner = withIterations(2, () -> new ESRandomizedRunner(FailingFixture.class, VINTAGE_LIKE_FILTER_PREFIX));

        String printed = captureStandardError(() -> runWithIterations(2, runner, new RunNotifier()));

        // 2 variants, 2 iterations
        assertThat(countOccurrences(printed, "REPRODUCE WITH:"), equalTo(4));
        assertThat(printed, not(containsString("{seed=")));
        assertThat(printed, not(containsString(" seed=[")));
        assertThat(countOccurrences(printed, "-Dtests.seed="), equalTo(4));
    }

    @SuppressForbidden(reason = "the repro line is printed to the standard error")
    private static String captureStandardError(ThrowingRunnable body) throws Exception {
        PrintStream originalErr = System.err;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setErr(new PrintStream(captured, true, StandardCharsets.UTF_8));
        try {
            body.run();
        } finally {
            System.setErr(originalErr);
        }
        return captured.toString(StandardCharsets.UTF_8);
    }

    private static int countOccurrences(String text, String part) {
        int count = 0;
        for (int index = text.indexOf(part); index >= 0; index = text.indexOf(part, index + part.length())) {
            count++;
        }
        return count;
    }

    /** Registered with {@code @Listeners}, and rejects every test it is told about. */
    public static final class RejectingListener extends RunListener {
        @Override
        public void testStarted(Description description) {
            throw new IllegalStateException("rejects " + description.getMethodName());
        }
    }

    /** The failures that the peer of {@link RejectingListener} was told about. */
    private static final List<String> PEER_FAILURES = new CopyOnWriteArrayList<>();

    /** Registered with {@code @Listeners} after {@link RejectingListener}, which does not throw, and records the failures it hears of. */
    public static final class PeerListener extends RunListener {
        @Override
        public void testFailure(Failure failure) {
            PEER_FAILURES.add(failure.getDescription() + " : " + failure.getException());
        }
    }

    @Listeners({ RejectingListener.class, PeerListener.class })
    @TestMethodProviders({ JUnit3MethodProvider.class })
    public static class RejectedFixture {
        public void testOne() {}
    }

    /**
     * {@link RandomizedRunner} gives an exception thrown by one of the listeners to the wrapped notifier.
     * It has to reach the actual notifier from the wrapper, too, so that Vintage reports it as a test mechanism failure, and the other
     * listeners of the test class, which handled the event without a problem, have to hear of it, as they do from a plain
     * {@link RandomizedRunner}.
     */
    public void testExceptionOfAListenerOfTheTestClassIsReportedToTheActualNotifier() throws Exception {
        PEER_FAILURES.clear();
        List<Failure> plainFailures = runAndCollectFailures(plainRunnerWithoutIterations(RejectedFixture.class));
        List<String> plainPeerFailures = List.copyOf(PEER_FAILURES);

        PEER_FAILURES.clear();
        List<Failure> failures = runAndCollectFailures(runnerWithoutIterations(RejectedFixture.class, VINTAGE_LIKE_FILTER_PREFIX));
        List<String> peerFailures = List.copyOf(PEER_FAILURES);

        assertThat(plainFailures.size(), equalTo(1));
        assertThat(failures.size(), equalTo(1));
        assertThat(failures.get(0).getDescription(), equalTo(Description.TEST_MECHANISM));
        assertThat(failures.get(0).getException().getMessage(), equalTo(plainFailures.get(0).getException().getMessage()));
        assertThat(plainPeerFailures.size(), equalTo(1));
        assertThat(peerFailures, equalTo(plainPeerFailures));
    }

    /** Registered with {@code @Listeners}, and throws when it is told about a failure, as an unlucky listener of the test class may. */
    public static final class FailureRejectingListener extends RunListener {
        @Override
        public void testFailure(Failure failure) {
            throw new IllegalStateException("rejects failure " + failure.getException().getMessage());
        }
    }

    @Listeners({ RejectingListener.class, FailureRejectingListener.class, PeerListener.class })
    @TestMethodProviders({ JUnit3MethodProvider.class })
    public static class DoublyRejectedFixture {
        public void testOne() {}
    }

    /**
     * A listener that throws when it is told about the failure of another listener must not be told about its own failure again, which
     * would make it throw again, and so on, until the stack is exhausted. A plain {@link RandomizedRunner} does not tell a listener
     * about the failure it caused, and neither does the wrapper.
     */
    public void testListenerThatRejectsFailuresIsNotToldAboutItsOwn() throws Exception {
        PEER_FAILURES.clear();
        List<Failure> plainFailures = runAndCollectFailures(plainRunnerWithoutIterations(DoublyRejectedFixture.class));
        List<String> plainPeerFailures = List.copyOf(PEER_FAILURES);

        PEER_FAILURES.clear();
        List<Failure> failures = runAndCollectFailures(runnerWithoutIterations(DoublyRejectedFixture.class, VINTAGE_LIKE_FILTER_PREFIX));
        List<String> peerFailures = List.copyOf(PEER_FAILURES);

        // the rejection of the test, and the rejection of that failure. They are not necessarily told in the same order, as the wrapper
        // tells the actual notifier about a failure before the listeners, and a plain runner does not have a second notifier.
        assertThat(plainFailures.size(), equalTo(2));
        assertThat(
            failures.stream().map(f -> f.getException().getMessage()).toList(),
            containsInAnyOrder(plainFailures.stream().map(f -> f.getException().getMessage()).toArray(String[]::new))
        );
        assertThat(peerFailures, containsInAnyOrder(plainPeerFailures.toArray(String[]::new)));
    }

    /** The events the {@link OrderRecordingListener} was told about, in order. */
    private static final List<String> RECORDED_ORDER = new CopyOnWriteArrayList<>();

    /** Registered with {@code @Listeners} after {@link RejectingListener}, and records in which order it hears of the events. */
    public static final class OrderRecordingListener extends RunListener {
        @Override
        public void testStarted(Description description) {
            RECORDED_ORDER.add("started");
        }

        @Override
        public void testFailure(Failure failure) {
            RECORDED_ORDER.add("failure");
        }

        @Override
        public void testFinished(Description description) {
            RECORDED_ORDER.add("finished");
        }
    }

    @Listeners({ RejectingListener.class, OrderRecordingListener.class })
    @TestMethodProviders({ JUnit3MethodProvider.class })
    public static class OrderedFixture {
        public void testOne() {}
    }

    /**
     * The failure of a listener is told to the other listeners once all of them have been told about the event that caused it, so a
     * listener that sets something up when a test starts has done it by the time it hears about the failure.
     */
    public void testFailureOfAListenerIsToldToThePeersAfterTheEvent() throws Exception {
        RECORDED_ORDER.clear();
        runAndCollectFailures(plainRunnerWithoutIterations(OrderedFixture.class));
        List<String> plainOrder = List.copyOf(RECORDED_ORDER);

        RECORDED_ORDER.clear();
        runAndCollectFailures(runnerWithoutIterations(OrderedFixture.class, VINTAGE_LIKE_FILTER_PREFIX));

        assertThat(plainOrder, equalTo(List.of("started", "failure", "finished")));
        assertThat(List.copyOf(RECORDED_ORDER), equalTo(plainOrder));
    }

    public void testTestsThatPassedBeforeARetryAreRemoved() throws Exception {
        ESRandomizedRunner runner = runnerWithRetryExclusions(ParameterizedFixture.class, "testOne {p=b}", "testTwo {p=a}");

        assertFlatChildren(runner.getDescription(), "testOne {p=a}", "testTwo {p=b}");
    }

    public void testTestsWithoutParametersThatPassedBeforeARetryAreRemoved() throws Exception {
        ESRandomizedRunner runner = runnerWithRetryExclusions(PlainFixture.class, "testTwo");

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testOne", "testThree"));
    }

    /** All the tests of a suite that failed before a retry passed: the suite failed outside them, so all of them run again. */
    public void testEveryTestRunsWhenAllPassedBeforeARetry() throws Exception {
        ESRandomizedRunner runner = runnerWithRetryExclusions(PlainFixture.class, "testOne", "testTwo", "testThree");

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testOne", "testTwo", "testThree"));
    }

    public void testRetryExclusionsOfOtherSuitesRemoveNothing() throws Exception {
        RetryExclusions exclusions = RetryExclusions.parse(List.of(ParameterizedFixture.class.getName() + "#testOne"));
        ESRandomizedRunner runner = withIterations(
            1,
            () -> new ESRandomizedRunner(PlainFixture.class, VINTAGE_LIKE_FILTER_PREFIX, exclusions)
        );

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testOne", "testTwo", "testThree"));
    }

    public void testVintageFiltersApplyToTheTestsLeftByRetryExclusions() throws Exception {
        ESRandomizedRunner runner = runnerWithRetryExclusions(PlainFixture.class, "testOne");

        runner.filter(new VintageLikeFilter("testTwo"));

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testThree"));
    }

    /** Vintage removing the last test the retry left still means that no tests remain. */
    public void testVintageFilterCanRemoveTheLastTestLeftByRetryExclusions() throws Exception {
        ESRandomizedRunner runner = runnerWithRetryExclusions(PlainFixture.class, "testOne", "testTwo");

        try {
            runner.filter(new VintageLikeFilter("testThree"));
            Assert.fail("expected " + NoTestsRemainException.class + " to be thrown");
        } catch (NoTestsRemainException ignored) {}
    }

    public void testTestsThatPassedBeforeARetryAreNotRun() throws Exception {
        EXECUTED_TESTS.set(0);
        ESRandomizedRunner runner = runnerWithRetryExclusions(CountingFixture.class, "testOne", "testThree");

        RecordedEvents events = new RecordedEvents();
        RunNotifier notifier = new RunNotifier();
        notifier.addListener(events);
        runWithIterations(1, runner, notifier);

        assertThat(EXECUTED_TESTS.get(), equalTo(1));
        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testTwo"));
    }

    /** With {@code tests.iters} the name Gradle reports, and the retry lists, has no seed, so every iteration of the test is removed. */
    public void testRetryExclusionsRemoveEveryIteration() throws Exception {
        RetryExclusions exclusions = RetryExclusions.parse(List.of(PlainFixture.class.getName() + "#testOne"));
        ESRandomizedRunner runner = withIterations(
            3,
            () -> new ESRandomizedRunner(PlainFixture.class, VINTAGE_LIKE_FILTER_PREFIX, exclusions)
        );

        assertThat(leafNames(runner.getDescription()), containsInAnyOrder("testTwo", "testThree"));
        assertThat(runner.getDescription().getChildren().size(), equalTo(6));
    }

    private static ESRandomizedRunner runnerWithRetryExclusions(Class<?> fixture, String... passedTests) throws Exception {
        List<String> lines = new ArrayList<>();
        for (String passedTest : passedTests) {
            lines.add(fixture.getName() + "#" + passedTest);
        }
        RetryExclusions exclusions = RetryExclusions.parse(lines);
        return withIterations(1, () -> new ESRandomizedRunner(fixture, VINTAGE_LIKE_FILTER_PREFIX, exclusions));
    }

    private static List<Failure> runAndCollectFailures(Runner runner) throws Exception {
        RecordedEvents events = new RecordedEvents();
        List<Failure> failures = new ArrayList<>();
        RunNotifier notifier = new RunNotifier();
        notifier.addListener(events);
        notifier.addListener(new RunListener() {
            @Override
            public void testFailure(Failure failure) {
                failures.add(failure);
            }
        });
        runWithIterations(1, runner, notifier);
        return failures;
    }

    /** Method names the listeners saw while a {@link ListenedFixture} ran. */
    private static final List<String> LISTENED_NAMES = new CopyOnWriteArrayList<>();

    public static final class NameRecordingListener extends RunListener {
        @Override
        public void testStarted(Description description) {
            LISTENED_NAMES.add(description.getMethodName());
        }
    }

    @Listeners({ NameRecordingListener.class })
    @TestMethodProviders({ JUnit3MethodProvider.class })
    public static class ListenedFixture {
        public void testOne() {}
    }

    /**
     * The {@code @Listeners} of the test class, such as the one that prints how to reproduce a failure, need the seed of the iteration,
     * which is what makes it different from the others. They are called by {@link RandomizedRunner}, before the events are translated.
     */
    public void testListenersOfTheTestClassSeeTheSeedsOfIterations() throws Exception {
        LISTENED_NAMES.clear();
        ESRandomizedRunner runner = withIterations(3, () -> new ESRandomizedRunner(ListenedFixture.class, VINTAGE_LIKE_FILTER_PREFIX));
        RecordedEvents events = new RecordedEvents();
        RunNotifier notifier = new RunNotifier();
        notifier.addListener(events);

        runWithIterations(3, runner, notifier);

        assertThat(LISTENED_NAMES.size(), equalTo(3));
        for (String name : LISTENED_NAMES) {
            Assert.assertNotNull(name, IterationSeeds.seedOf(name));
        }
        assertThat(events.started.size(), equalTo(3));
        for (Description description : events.started) {
            assertFalse(description.getMethodName(), SEED_IN_NAME.matcher(description.getMethodName()).find());
        }
    }

    /**
     * The direct children are exactly the given tests: no suites, no unnamed descriptions, and every test appears the same number of
     * times, which is more than once only when {@code tests.iters} repeats them.
     */
    private static void assertFlatChildren(Description description, String... expectedNames) {
        for (Description child : description.getChildren()) {
            Assert.assertTrue("not a test: " + child, child.isTest() && child.getMethodName() != null);
        }
        Map<String, Long> counts = countByName(description.getChildren());
        assertThat(counts.keySet(), containsInAnyOrder(expectedNames));
        assertThat(new HashSet<>(counts.values()).size(), equalTo(1));
    }

    private static Map<String, Long> countByName(Collection<Description> descriptions) {
        return descriptions.stream()
            .collect(Collectors.groupingBy(d -> withoutSeed(d.getMethodName()), TreeMap::new, Collectors.counting()));
    }

    private static ESRandomizedRunner parameterizedFixtureRunner() throws Exception {
        return runnerWithoutIterations(ParameterizedFixture.class, VINTAGE_LIKE_FILTER_PREFIX);
    }

    /**
     * The build forwards {@code -Dtests.iters} to the JVM of these tests, and the runners read it when they are created, so a test that
     * relies on every test running once has to say so.
     */
    private static ESRandomizedRunner runnerWithoutIterations(Class<?> fixture, String vintageFilterClassNamePrefix) throws Exception {
        return withIterations(1, () -> new ESRandomizedRunner(fixture, vintageFilterClassNamePrefix));
    }

    /** The same as {@link #runnerWithoutIterations} for a runner that is not wrapped. */
    private static RandomizedRunner plainRunnerWithoutIterations(Class<?> fixture) throws Exception {
        return withIterations(1, () -> new RandomizedRunner(fixture));
    }

    /** The method names of the tests of a description, without the seed {@code tests.iters} adds, so they can be compared. */
    private static Set<String> leafNames(Description description) {
        Set<String> names = new TreeSet<>();
        collectLeafNames(description, names);
        return names;
    }

    private static void collectLeafNames(Description description, Set<String> names) {
        if (description.isTest()) {
            // A method whose variants were all removed stays as a suite description without children, which is not a test
            if (description.getMethodName() != null) {
                names.add(withoutSeed(description.getMethodName()));
            }
        } else {
            for (Description child : description.getChildren()) {
                collectLeafNames(child, names);
            }
        }
    }

    private static String withoutSeed(String methodName) {
        return SEED_IN_NAME.matcher(methodName).replaceAll("").replace(" {}", "");
    }

    /**
     * Accepts only descriptions whose method name is exactly one of the given ones, as the filter Gradle builds for
     * {@code --tests Class.method} does. Unlike {@link RejectingFilter} it says "no" to anything else, so it also rejects descriptions
     * that carry the {@code seed=[...]} suffix added by {@code tests.iters}.
     */
    public static final class VintageLikeSelectingFilter extends Filter {
        private final Set<String> selected;

        VintageLikeSelectingFilter(String... selected) {
            this.selected = Set.of(selected);
        }

        @Override
        public boolean shouldRun(Description description) {
            // like Gradle's matcher, the suite is accepted when any of its children is
            if (description.getMethodName() == null) {
                return description.getChildren().stream().anyMatch(this::shouldRun);
            }
            return selected.contains(description.getMethodName());
        }

        @Override
        public String describe() {
            return "selects " + selected;
        }
    }

    private static final String VINTAGE_SELECTING_FILTER_PREFIX = ESRandomizedRunnerTests.class.getName() + "$VintageLikeSelecting";

    /** The runner creates its {@link RandomizedRunner} again to run, which reads {@code tests.iters} again. */
    private static void runWithIterations(int iters, Runner runner, RunNotifier notifier) throws Exception {
        withIterations(iters, () -> {
            runner.run(notifier);
            return null;
        });
    }

    @SuppressForbidden(reason = "tests.iters is read from the system properties when a runner is created")
    private static <T> T withIterations(int iters, ThrowingSupplier<T> body) throws Exception {
        String key = "tests.iters";
        String previous = System.getProperty(key);
        System.setProperty(key, Integer.toString(iters));
        try {
            return body.get();
        } finally {
            if (previous == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, previous);
            }
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    @FunctionalInterface
    private interface ThrowingSupplier<T> {
        T get() throws Exception;
    }
}
