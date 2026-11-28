/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * The reconstructed {@code _source} of a multivalued field keeps the relative order of its values and every occurrence of a repeated
 * value, whatever the field type, mode, source mode, codec and indexing strategy. Each of the first three helpers states one part
 * of that contract with its own documents, so that a failure says which part a type breaks:
 *
 * <ul>
 *   <li>{@link #assertOrderKept}: arrays of distinct values, sorted, reversed, unsorted and large, and scalars.
 *   <li>{@link #assertDuplicatesKept}: arrays of repeated values, adjacent, apart, all equal and large, compared without their order.
 *   <li>{@link #assertSequenceKept}: arrays that mix both, compared value by value.
 *   <li>{@link #assertSequenceKeptAroundNulls}: arrays in which a null separates equal values, with the nulls left out of the comparison.
 *   <li>{@link #assertSortedWithDuplicatesKept} and {@link #assertSortedWithDuplicatesKeptAroundNulls}: the sequence checks for a type that
 *       returns its values sorted with the duplicates kept.
 * </ul>
 *
 * <p>The values are compared in the {@link Scenario#canonical} form, so a documented normalization of a value, such as the reduced
 * precision of a {@code geo_point}, is not a failure. Expected values come from the input. Each helper reads the source of every
 * document across the segments and again after a force merge. The documents hold no null, which belongs to the null contract,
 * except for {@link #assertSequenceKeptAroundNulls}, which leaves the nulls out of the comparison.
 */
public abstract class AbstractColumnarOrderContractTestCase extends AbstractColumnarSourceContractTestCase {

    private static final int LARGE_ARRAY = 300;

    protected final void assertOrderKept(Scenario scenario, IndexingStrategy strategy) throws IOException {
        assertOrderKept(scenario, strategy, ALL);
    }

    protected final void assertOrderKept(Scenario scenario, IndexingStrategy strategy, Predicate<Configuration> slice) throws IOException {
        final List<Object> pool = distinctValues(scenario, LARGE_ARRAY);
        final List<Object> few = pool.subList(0, Math.min(5, pool.size()));
        final List<Object> ascending = new ArrayList<>(few);
        ascending.sort((a, b) -> compareNaturally(scenario, a, b));
        final List<Object> descending = new ArrayList<>(ascending);
        Collections.reverse(descending);
        final List<Object> unsorted = new ArrayList<>(few);
        for (int attempt = 0; attempt < 100 && few.size() > 2 && (unsorted.equals(ascending) || unsorted.equals(descending)); attempt++) {
            Collections.shuffle(unsorted, random());
        }
        assertSequences(
            scenario,
            strategy,
            slice,
            List.of(
                new CaseGroup(Shape.SCALARS, List.of(new Case("scalar", scalar(pool.get(0))), new Case("scalar", scalar(pool.get(1))))),
                new CaseGroup(
                    Shape.ARRAYS,
                    List.of(
                        new Case("sorted", array(ascending.toArray())),
                        new Case("reversed", array(descending.toArray())),
                        new Case("unsorted", array(unsorted.toArray())),
                        new Case("one element", array(pool.get(0))),
                        new Case("large", array(pool.toArray()))
                    )
                )
            ),
            false
        );
    }

    protected final void assertDuplicatesKept(Scenario scenario, IndexingStrategy strategy) throws IOException {
        assertDuplicatesKept(scenario, strategy, ALL);
    }

    protected final void assertDuplicatesKept(Scenario scenario, IndexingStrategy strategy, Predicate<Configuration> slice)
        throws IOException {
        final List<Object> v = distinctValues(scenario, 3);
        final Object a = v.get(0);
        final Object b = v.get(1);
        assertSequences(
            scenario,
            strategy,
            slice,
            List.of(
                new CaseGroup(
                    Shape.ARRAYS,
                    List.of(
                        new Case("adjacent", array(a, a, b, b)),
                        new Case("apart", array(a, b, a, b)),
                        new Case("all equal", array(a, a, a))
                    )
                ),
                new CaseGroup(
                    Shape.ARRAYS,
                    List.of(new Case("pair", array(b, b)), new Case("large", array(repeatedValues(v, LARGE_ARRAY).toArray())))
                )
            ),
            true
        );
    }

    protected final void assertSequenceKept(Scenario scenario, IndexingStrategy strategy) throws IOException {
        assertSequenceKept(scenario, strategy, ALL);
    }

    // NOTE: the nulls that the source still holds are left out of both sides. Whether nulls are dropped is the null contract, and a
    // value that a null separates from an equal one must not be merged with it, which is the contract of this class.
    protected final void assertSequenceKeptAroundNulls(Scenario scenario, IndexingStrategy strategy) {
        assertSequences(scenario, strategy, ALL, aroundNullsGroups(scenario), false, true);
    }

    protected final void assertSortedWithDuplicatesKeptAroundNulls(Scenario scenario, IndexingStrategy strategy) {
        assertSequences(scenario, strategy, ALL, aroundNullsGroups(scenario), false, true, true);
    }

    private static List<CaseGroup> aroundNullsGroups(Scenario scenario) {
        final List<Object> v = distinctValues(scenario, 2);
        final Object a = v.get(0);
        final Object b = v.get(1);
        return List.of(
            new CaseGroup(
                Shape.NULL_ELEMENTS,
                List.of(new Case("b null a b", array(b, null, a, b)), new Case("a b null b", array(a, b, null, b)))
            ),
            new CaseGroup(Shape.NULL_ELEMENTS, List.of(new Case("a null a", array(a, null, a))))
        );
    }

    protected final void assertSequenceKept(Scenario scenario, IndexingStrategy strategy, Predicate<Configuration> slice)
        throws IOException {
        assertSequences(scenario, strategy, slice, sequenceGroups(scenario), false);
    }

    // NOTE: for a type that returns its values sorted with the duplicates kept. The expected sequence is the sorted input, which
    // differs from the input in these groups, so a type that keeps the order fails.
    protected final void assertSortedWithDuplicatesKept(Scenario scenario, IndexingStrategy strategy, Predicate<Configuration> slice)
        throws IOException {
        assertSequences(scenario, strategy, slice, sequenceGroups(scenario), false, false, true);
    }

    private static List<CaseGroup> sequenceGroups(Scenario scenario) {
        final List<Object> v = distinctValues(scenario, 5);
        final Object a = v.get(0);
        final Object b = v.get(1);
        final List<Case> second = new ArrayList<>(
            List.of(new Case("b a a", array(b, a, a)), new Case("large", array(repeatedValues(v, LARGE_ARRAY).toArray())))
        );
        if (v.size() > 2) {
            second.add(new Case("c a b a c", array(v.get(2), a, b, a, v.get(2))));
        }
        return List.of(
            new CaseGroup(
                Shape.ARRAYS,
                List.of(new Case("b a b", array(b, a, b)), new Case("a b a", array(a, b, a)), new Case("a a b", array(a, a, b)))
            ),
            new CaseGroup(Shape.ARRAYS, second)
        );
    }

    private record Case(String shape, TestDocument document) {}

    private record CaseGroup(Shape shape, List<Case> cases) {}

    // NOTE: a BATCH test runs in every configuration, and the required batch check applies where the scenario lists the arrays as
    // batched. Elsewhere the arrays fall back to the rows of the batch, which is document indexing and never counted as batch coverage,
    // and the test exercises batch indexing as soon as a mapper accepts the column.

    private void assertSequences(
        Scenario scenario,
        IndexingStrategy strategy,
        Predicate<Configuration> slice,
        List<CaseGroup> groups,
        boolean ignoreOrder
    ) {
        assertSequences(scenario, strategy, slice, groups, ignoreOrder, false);
    }

    private void assertSequences(
        Scenario scenario,
        IndexingStrategy strategy,
        Predicate<Configuration> slice,
        List<CaseGroup> groups,
        boolean ignoreOrder,
        boolean ignoreNulls
    ) {
        assertSequences(scenario, strategy, slice, groups, ignoreOrder, ignoreNulls, false);
    }

    private void assertSequences(
        Scenario scenario,
        IndexingStrategy strategy,
        Predicate<Configuration> slice,
        List<CaseGroup> groups,
        boolean ignoreOrder,
        boolean ignoreNulls,
        boolean sortExpected
    ) {
        final List<DocumentGroup> documentGroups = groups.stream()
            .map(group -> new DocumentGroup(group.shape(), group.cases().stream().map(Case::document).toList()))
            .toList();
        final List<Case> cases = groups.stream().flatMap(group -> group.cases().stream()).toList();
        forEachConfiguration(scenario, strategy, slice, documentGroups, (configuration, mapperService, indexWriter, documents) -> {
            final List<AssertionError> failures = new ArrayList<>();
            for (final boolean merged : new boolean[] { false, true }) {
                if (merged) {
                    indexWriter.forceMerge(1);
                }
                final List<String> sources = sourcesOfAllSegments(mapperService, indexWriter, merged);
                assertEquals("documents", documents.size(), sources.size());
                for (int i = 0; i < documents.size(); i++) {
                    try {
                        final List<?> slots = sortExpected ? sorted(scenario, documents.get(i).slots()) : documents.get(i).slots();
                        assertSourceHoldsSequence(scenario, slots, sources.get(i), ignoreOrder, ignoreNulls);
                    } catch (AssertionError e) {
                        failures.add(withContext("merged=" + merged + " " + cases.get(i).shape(), e));
                    }
                }
            }
            if (failures.isEmpty() == false) {
                throw aggregate(failures.size() + " documents failed", failures);
            }
        });
    }

    protected static void assertSourceHoldsSequence(
        Scenario scenario,
        List<?> slots,
        String source,
        boolean ignoreOrder,
        boolean ignoreNulls
    ) throws IOException {
        final List<Object> actualValues = valuesOf(source);
        if (ignoreNulls == false && actualValues.stream().anyMatch(Objects::isNull)) {
            throw new AssertionError("the source holds a null element: " + actualValues);
        }
        final List<String> expected = canonicalValues(scenario, slots, ignoreNulls);
        final List<String> actual = canonicalValues(scenario, actualValues, ignoreNulls);
        if (ignoreOrder) {
            Collections.sort(expected);
            Collections.sort(actual);
        }
        if (expected.equals(actual) == false) {
            throw new AssertionError(describe(expected, actual));
        }
    }

    private static List<Object> sorted(Scenario scenario, List<?> values) {
        final List<Object> sorted = new ArrayList<>(values.stream().filter(Objects::nonNull).toList());
        sorted.sort((x, y) -> compareNaturally(scenario, x, y));
        return sorted;
    }

    private static List<Object> valuesOf(String source) throws IOException {
        final Map<String, Object> parsed = XContentHelper.convertToMap(JsonXContent.jsonXContent, source, false);
        final Object value = parsed.get(FIELD);
        if (value == null) {
            return List.of();
        }
        return value instanceof List<?> list ? new ArrayList<>(list) : List.of(value);
    }

    private static List<String> canonicalValues(Scenario scenario, List<?> values, boolean ignoreNulls) {
        final List<String> canonical = new ArrayList<>(values.size());
        for (final Object value : values) {
            if (value != null) {
                canonical.add(scenario.canonical().apply(value));
            } else if (ignoreNulls == false) {
                throw new AssertionError("a null element in " + values);
            }
        }
        return canonical;
    }

    private static String describe(List<String> expected, List<String> actual) {
        int first = 0;
        while (first < expected.size() && first < actual.size() && expected.get(first).equals(actual.get(first))) {
            first++;
        }
        final String detail = "expected " + expected.size() + " values, got " + actual.size() + ", first difference at " + first;
        if (expected.size() <= 10 && actual.size() <= 10) {
            return detail + ": expected " + expected + " but was " + actual;
        }
        return detail
            + ": expected "
            + (first < expected.size() ? expected.get(first) : "end")
            + " but was "
            + (first < actual.size() ? actual.get(first) : "end");
    }

    private static List<Object> distinctValues(Scenario scenario, int count) {
        final List<Object> values = new ArrayList<>();
        final List<String> seen = new ArrayList<>();
        for (int attempt = 0; attempt < count * 20 && values.size() < count; attempt++) {
            final Object value = scenario.values().get();
            final String canonical = scenario.canonical().apply(value);
            if (seen.contains(canonical) == false) {
                seen.add(canonical);
                values.add(value);
            }
        }
        assertTrue("the scenario must offer two distinct values", values.size() >= 2);
        return values;
    }

    private static List<Object> repeatedValues(List<Object> values, int count) {
        final List<Object> repeated = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            repeated.add(i < values.size() * 2 ? values.get(i % values.size()) : values.get(randomIntBetween(0, values.size() - 1)));
        }
        return repeated;
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static int compareNaturally(Scenario scenario, Object a, Object b) {
        if (a instanceof Number x && b instanceof Number y) {
            return new BigDecimal(x.toString()).compareTo(new BigDecimal(y.toString()));
        }
        if (a instanceof Comparable comparable && a.getClass() == b.getClass()) {
            return comparable.compareTo(b);
        }
        return scenario.canonical().apply(a).compareTo(scenario.canonical().apply(b));
    }
}
