/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.coveringarray;

import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class CoveringArrayTests extends ESTestCase {

    /** A random parameter set: 4 to 8 parameters with 2 to 4 values each, named p0..pn with values v0..vm. */
    private static List<CoveringArray.Parameter> randomParameters() {
        List<CoveringArray.Parameter> parameters = new ArrayList<>();
        int count = between(4, 8);
        for (int p = 0; p < count; p++) {
            List<String> values = new ArrayList<>();
            int valueCount = between(2, 4);
            for (int v = 0; v < valueCount; v++) {
                values.add("v" + v);
            }
            parameters.add(new CoveringArray.Parameter("p" + p, values));
        }
        return parameters;
    }

    public void testEveryTupleIsCovered() {
        List<CoveringArray.Parameter> parameters = randomParameters();
        // randomParameters gives at least 4 parameters, so 4 is also the strength equal to the number of parameters
        int strength = between(1, 4);
        List<CoveringArray.Row> rows = CoveringArray.generate(parameters, strength, row -> true);
        assertCovers(parameters, strength, rows, row -> true);
        for (CoveringArray.Row row : rows) {
            for (CoveringArray.Parameter parameter : parameters) {
                assertThat(row.values(), hasKey(parameter.name()));
            }
        }
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> rows.get(0).get("missing"));
        assertThat(e.getMessage(), containsString("unknown parameter [missing]"));
    }

    public void testFarFewerRowsThanTheFullProduct() {
        List<CoveringArray.Parameter> parameters = randomParameters();
        long product = 1;
        for (CoveringArray.Parameter parameter : parameters) {
            product *= parameter.values().size();
        }
        List<CoveringArray.Row> rows = CoveringArray.generate(parameters, 2, row -> true);
        assertThat(rows.size(), lessThan((int) product));
    }

    public void testConstraintIsNeverViolatedAndStillCovered() {
        List<CoveringArray.Parameter> parameters = randomParameters();
        // p1 may only take its first value when p0 takes its first value
        Predicate<Map<String, String>> constraint = row -> {
            String p0 = row.get("p0");
            String p1 = row.get("p1");
            if (p0 == null || p1 == null) {
                return true;
            }
            return p1.equals("v0") == false || p0.equals("v0");
        };
        int strength = between(2, 3);
        List<CoveringArray.Row> rows = CoveringArray.generate(parameters, strength, constraint);
        for (CoveringArray.Row row : rows) {
            assertTrue("constraint violated by " + row, constraint.test(row.values()));
        }
        assertCovers(parameters, strength, rows, constraint);
    }

    /**
     * A constraint between two parameters that are added late must not inflate the array. The generator judges a value only against the
     * values already chosen, so forbidding one pair costs about as many rows as it removes from the coverage target.
     */
    public void testConstraintBetweenLateParametersKeepsTheArraySmall() {
        List<CoveringArray.Parameter> parameters = new ArrayList<>();
        for (int p = 0; p < 10; p++) {
            parameters.add(CoveringArray.Parameter.of("p" + p, "v0", "v1", "v2"));
        }
        // v0 is p9's first value: a generator that pre-filled p9 with it before adding p9 would reject p8=v1 in every existing row
        Predicate<Map<String, String>> constraint = row -> ("v1".equals(row.get("p8")) && "v0".equals(row.get("p9"))) == false;
        int unconstrained = CoveringArray.generate(parameters, 3, row -> true).size();
        List<CoveringArray.Row> rows = CoveringArray.generate(parameters, 3, constraint);
        for (CoveringArray.Row row : rows) {
            assertTrue("constraint violated by " + row, constraint.test(row.values()));
        }
        assertCovers(parameters, 3, rows, constraint);
        assertThat(rows.size(), lessThanOrEqualTo(unconstrained + unconstrained / 10));
    }

    /**
     * A combination that no full row can hold only because of a parameter added later is not part of the coverage target, and must not
     * make generation fail when that parameter is added.
     */
    public void testConflictThroughALaterParameterIsNotCovered() {
        List<CoveringArray.Parameter> parameters = new ArrayList<>();
        for (int p = 0; p < 5; p++) {
            parameters.add(CoveringArray.Parameter.of("p" + p, "v0", "v1"));
        }
        // p0=v0 needs p4=v0 and p1=v0 needs p4=v1, so no row can hold p0=v0 with p1=v0, though that pair breaks no rule on its own
        Predicate<Map<String, String>> constraint = row -> ("v0".equals(row.get("p0")) && "v1".equals(row.get("p4"))) == false
            && ("v0".equals(row.get("p1")) && "v0".equals(row.get("p4"))) == false;
        int strength = between(2, 3);
        List<CoveringArray.Row> rows = CoveringArray.generate(parameters, strength, constraint);
        for (CoveringArray.Row row : rows) {
            assertTrue("constraint violated by " + row, constraint.test(row.values()));
        }
        assertCovers(parameters, strength, rows, constraint);
    }

    public void testInvalidParametersAreRejected() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> CoveringArray.Parameter.of("p"));
        assertThat(e.getMessage(), equalTo("parameter [p] has no values"));
        assertThat(CoveringArray.Parameter.of("p", "v1", "v0", "v1").values(), equalTo(List.of("v1", "v0")));
        List<CoveringArray.Parameter> duplicateNames = List.of(
            CoveringArray.Parameter.of("p", "v0"),
            CoveringArray.Parameter.of("p", "v1")
        );
        e = expectThrows(IllegalArgumentException.class, () -> CoveringArray.generate(duplicateNames, 1, row -> true));
        assertThat(e.getMessage(), equalTo("duplicate parameter [p]"));
        List<CoveringArray.Parameter> parameters = randomParameters();
        int strength = randomBoolean() ? 0 : parameters.size() + 1;
        e = expectThrows(IllegalArgumentException.class, () -> CoveringArray.generate(parameters, strength, row -> true));
        assertThat(e.getMessage(), equalTo("strength must be between 1 and the number of parameters, got " + strength));
    }

    /** Every t-tuple that some constraint-satisfying full row can contain must appear in the rows. */
    private static void assertCovers(
        List<CoveringArray.Parameter> parameterList,
        int strength,
        List<CoveringArray.Row> rows,
        Predicate<Map<String, String>> constraint
    ) {
        Map<String, List<String>> parameters = new LinkedHashMap<>();
        for (CoveringArray.Parameter parameter : parameterList) {
            parameters.put(parameter.name(), parameter.values());
        }
        List<String> names = List.copyOf(parameters.keySet());
        for (List<String> columns : parameterSubsets(names, strength)) {
            for (Map<String, String> tuple : combinations(parameters, columns)) {
                if (satisfiable(parameters, tuple, constraint) == false) {
                    continue;
                }
                boolean found = rows.stream()
                    .anyMatch(row -> tuple.entrySet().stream().allMatch(e -> e.getValue().equals(row.get(e.getKey()))));
                assertTrue("tuple " + tuple + " not covered by " + rows.size() + " rows", found);
            }
        }
    }

    private static boolean satisfiable(
        Map<String, List<String>> parameters,
        Map<String, String> partial,
        Predicate<Map<String, String>> c
    ) {
        if (c.test(partial) == false) {
            return false;
        }
        for (String name : parameters.keySet()) {
            if (partial.containsKey(name) == false) {
                for (String v : parameters.get(name)) {
                    Map<String, String> next = new LinkedHashMap<>(partial);
                    next.put(name, v);
                    if (satisfiable(parameters, next, c)) {
                        return true;
                    }
                }
                return false;
            }
        }
        return true;
    }

    private static List<List<String>> parameterSubsets(List<String> names, int r) {
        List<List<String>> out = new ArrayList<>();
        parameterSubsets(names, r, 0, new ArrayList<>(), out);
        return out;
    }

    private static void parameterSubsets(List<String> names, int r, int from, List<String> current, List<List<String>> out) {
        if (current.size() == r) {
            out.add(List.copyOf(current));
            return;
        }
        for (int i = from; i < names.size(); i++) {
            current.add(names.get(i));
            parameterSubsets(names, r, i + 1, current, out);
            current.remove(current.size() - 1);
        }
    }

    private static List<Map<String, String>> combinations(Map<String, List<String>> parameters, List<String> columns) {
        List<Map<String, String>> out = new ArrayList<>();
        out.add(new LinkedHashMap<>());
        for (String column : columns) {
            List<Map<String, String>> next = new ArrayList<>();
            for (Map<String, String> prefix : out) {
                for (String v : parameters.get(column)) {
                    Map<String, String> extended = new LinkedHashMap<>(prefix);
                    extended.put(column, v);
                    next.add(extended);
                }
            }
            out = next;
        }
        Set<Map<String, String>> distinct = new HashSet<>(out);
        return new ArrayList<>(distinct);
    }
}
