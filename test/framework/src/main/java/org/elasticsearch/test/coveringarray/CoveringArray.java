/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test.coveringarray;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Generates a t-way covering array: a list of rows, each assigning one value to every parameter, such that every combination of values
 * of every t parameters appears in at least one row. Empirically most configuration bugs are triggered by two or three interacting
 * parameters, so a 3-way array over a few dozen parameters finds most of what exhaustive testing would, in a few hundred rows instead of
 * millions.
 * <p>
 * This is an IPOG variant (IPOG is used by NIST ACTS): start with all combinations of the first t parameters, then add one parameter at a
 * time. Horizontal extension gives every existing row the value that covers the most still-uncovered combinations. Vertical extension
 * starts a new row from a combination that remains, and gives each of the row's other slots the value that covers the most of the
 * others that remain. A row leaves the parameters not added yet empty until they are added, so the constraint judges a value only
 * against values already chosen, never against a placeholder that a later extension would replace. Rows are deterministic for a given
 * parameter list and constraint.
 * <p>
 * A constraint keeps invalid combinations out of the rows. Example: parameters {@code type} ({@code keyword}, {@code long}) and
 * {@code ignore_malformed} ({@code true}, {@code false}). A {@code keyword} field has no {@code ignore_malformed} parameter, so a row with
 * {@code type=keyword} and {@code ignore_malformed=true} would fail when the test creates the mapping, for a reason that is not a bug.
 * This constraint forbids that pair:
 * <pre>{@code
 * Predicate<Map<String, String>> constraint = row ->
 *     ("keyword".equals(row.get("type")) && "true".equals(row.get("ignore_malformed"))) == false;
 * }</pre>
 * No row then contains {@code type=keyword} with {@code ignore_malformed=true}, and that pair is not part of the coverage target.
 * <p>
 * The generator also calls the constraint on partial rows while it builds them. Parameters not assigned yet are absent from the map, so
 * {@code row.get} returns null for them. The constraint must return false only when the values already assigned conflict: in the
 * example, a partial row with only {@code type=keyword} is allowed, since {@code ignore_malformed} can still become {@code false}.
 * <p>
 * This class implements the algorithm only and knows nothing about Elasticsearch: parameters and values are plain strings, and it imports
 * only the JDK. Keep it that way, so the rows can be tested and checked without running any Elasticsearch code. What a parameter means,
 * which combinations an index accepts, and reading system properties such as the strength belong in the test that calls it, and reach
 * this class only as parameters, a strength and a constraint.
 */
public final class CoveringArray {

    /**
     * One dimension of the array: a name and every value it can take, as strings.
     */
    public record Parameter(String name, List<String> values) {
        public Parameter {
            // drop duplicate values
            values = List.copyOf(new LinkedHashSet<>(values));
            if (values.isEmpty()) {
                throw new IllegalArgumentException("parameter [" + name + "] has no values");
            }
        }

        public static Parameter of(String name, String... values) {
            return new Parameter(name, List.of(values));
        }
    }

    /**
     * One row of the array: the value it gives each parameter, in parameter order.
     */
    public record Row(Map<String, String> values) {
        public Row {
            values = Collections.unmodifiableMap(new LinkedHashMap<>(values));
        }

        /** The value of the parameter. Throws on a name that is not a parameter, so a misspelt name fails here and not downstream. */
        public String get(String parameter) {
            String value = values.get(parameter);
            if (value == null) {
                throw new IllegalArgumentException("unknown parameter [" + parameter + "], expected one of " + values.keySet());
            }
            return value;
        }

        public boolean is(String parameter, String value) {
            return get(parameter).equals(value);
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            values.forEach((k, v) -> sb.append(sb.isEmpty() ? "" : ",").append(k).append('=').append(v));
            return sb.toString();
        }
    }

    private final List<String> names;
    private final List<List<String>> values;
    private final Predicate<Map<String, String>> constraint;

    private CoveringArray(List<Parameter> parameters, Predicate<Map<String, String>> constraint) {
        this.names = parameters.stream().map(Parameter::name).toList();
        this.values = parameters.stream().map(Parameter::values).toList();
        this.constraint = constraint;
    }

    /**
     * Generates the rows of a covering array: every combination of values of every {@code strength} parameters appears in at least one
     * row, except combinations the constraint forbids. The same input always gives the same rows, independent of the test seed.
     *
     * @param parameters the parameters, in the order the generator should add them. Put the parameters that other
     *                   constraints depend on first: this keeps rows satisfiable early and the array small.
     * @param strength   t: every combination of values of every t parameters appears in some row
     * @param constraint which partial rows are allowed; see the class comment. Must give the same answer for the same partial row every
     *                   time it is called, otherwise generation can fail with an exception
     * @return the rows, as an unmodifiable list; every row assigns a value to every parameter and satisfies the constraint
     * @throws IllegalArgumentException if {@code strength} is not between 1 and the number of parameters, or two parameters share a name
     */
    public static List<Row> generate(List<Parameter> parameters, int strength, Predicate<Map<String, String>> constraint) {
        if (strength < 1 || strength > parameters.size()) {
            throw new IllegalArgumentException("strength must be between 1 and the number of parameters, got " + strength);
        }
        Set<String> names = new HashSet<>();
        for (Parameter parameter : parameters) {
            if (names.add(parameter.name()) == false) {
                throw new IllegalArgumentException("duplicate parameter [" + parameter.name() + "]");
            }
        }
        return new CoveringArray(parameters, constraint).generate(strength);
    }

    private List<Row> generate(int t) {
        List<String[]> rows = new ArrayList<>();

        // IPOG starting point: for exactly t parameters, every combination of their values is a strength-t covering array
        int[] firstColumns = new int[t];
        for (int i = 0; i < t; i++) {
            firstColumns[i] = i;
        }
        for (int position = 0; position < combinations(firstColumns); position++) {
            String[] row = new String[names.size()];
            assign(row, firstColumns, position);
            if (satisfiable(row)) {
                rows.add(row);
            }
        }

        // add the remaining parameters one at a time, covering every value combination of parameter k with t-1 earlier parameters
        for (int k = t; k < names.size(); k++) {
            // every set of t columns that the combinations to cover are over: t-1 of the parameters before k, then k
            List<int[]> columnSets = new ArrayList<>();
            for (int[] earlier : parameterSubsets(k, t - 1)) {
                int[] columns = Arrays.copyOf(earlier, t);
                columns[t - 1] = k;
                columnSets.add(columns);
            }

            // per column set, the combinations no row holds yet; a combination no row can hold under the constraint is never in it
            BitSet[] uncovered = new BitSet[columnSets.size()];
            for (int s = 0; s < uncovered.length; s++) {
                uncovered[s] = new BitSet();
                for (int position = 0; position < combinations(columnSets.get(s)); position++) {
                    String[] row = new String[names.size()];
                    assign(row, columnSets.get(s), position);
                    if (satisfiable(row)) {
                        uncovered[s].set(position);
                    }
                }
            }

            // horizontal extension: every existing row gets the value for parameter k that covers the most uncovered combinations
            for (String[] row : rows) {
                assignBest(row, k, columnSets, uncovered);
                markCovered(row, columnSets, uncovered);
            }

            // vertical extension: a combination still uncovered starts a new row, assigned up to parameter k. The slots the combination
            // leaves empty get the value that covers the most other uncovered combinations, so one new row usually covers many of them
            for (int s = 0; s < uncovered.length; s++) {
                for (int position = uncovered[s].nextSetBit(0); position >= 0; position = uncovered[s].nextSetBit(position + 1)) {
                    String[] row = new String[names.size()];
                    assign(row, columnSets.get(s), position);
                    for (int slot = 0; slot < k; slot++) {
                        if (row[slot] == null) {
                            assignBest(row, slot, columnSets, uncovered);
                        }
                    }
                    rows.add(row);
                    markCovered(row, columnSets, uncovered);
                }
            }
        }

        // convert generated rows into return type
        return rows.stream().map(row -> new Row(asMap(row))).toList();
    }

    /**
     * Gives one empty slot of the row the value that covers the most uncovered combinations, among the values that leave the row
     * satisfiable. The first such value wins a tie, which keeps the rows deterministic.
     */
    private void assignBest(String[] row, int slot, List<int[]> columnSets, BitSet[] uncovered) {
        String best = null;
        int bestGain = -1;
        for (String v : values.get(slot)) {
            row[slot] = v;
            if (satisfiable(row) == false) {
                continue;
            }
            int gain = 0;
            for (int s = 0; s < uncovered.length; s++) {
                int position = position(row, columnSets.get(s));
                if (position >= 0 && uncovered[s].get(position)) {
                    gain++;
                }
            }
            if (gain > bestGain) {
                best = v;
                bestGain = gain;
            }
        }
        if (best == null) {
            throw new IllegalStateException("row became unsatisfiable: " + Arrays.toString(row));
        }
        row[slot] = best;
    }

    /** Removes from the uncovered combinations every one the row holds. The row must have a value for every column of every set. */
    private void markCovered(String[] row, List<int[]> columnSets, BitSet[] uncovered) {
        for (int s = 0; s < uncovered.length; s++) {
            uncovered[s].clear(position(row, columnSets.get(s)));
        }
    }

    /** How many value combinations the columns have. */
    private int combinations(int[] columns) {
        int combinations = 1;
        for (int column : columns) {
            combinations = Math.multiplyExact(combinations, values.get(column).size());
        }
        return combinations;
    }

    /**
     * Numbers the value combinations of the columns from 0: the position of the combination the row holds, or -1 if the row has no value
     * for one of the columns.
     */
    private int position(String[] row, int[] columns) {
        int position = 0;
        for (int column : columns) {
            if (row[column] == null) {
                return -1;
            }
            position = position * values.get(column).size() + values.get(column).indexOf(row[column]);
        }
        return position;
    }

    /** Gives the row the value combination at the position, the inverse of {@link #position}. */
    private void assign(String[] row, int[] columns, int position) {
        for (int i = columns.length - 1; i >= 0; i--) {
            List<String> columnValues = values.get(columns[i]);
            row[columns[i]] = columnValues.get(position % columnValues.size());
            position /= columnValues.size();
        }
    }

    /** Whether some full row extends this partial one. Leaves the row as it is. */
    private boolean satisfiable(String[] row) {
        return satisfiable(row, asMap(row), 0);
    }

    /**
     * Depth-first search for values of the row's empty slots, from the given slot on, under which the constraint holds. The values tried
     * are added to {@code assigned} only, and removed again before returning.
     */
    private boolean satisfiable(String[] row, Map<String, String> assigned, int from) {
        // stop as soon as the values assigned so far conflict: no assignment of the empty slots can fix that
        if (constraint.test(assigned) == false) {
            return false;
        }
        int free = from;
        while (free < row.length && row[free] != null) {
            free++;
        }
        // no empty slot left and the constraint accepted the row
        if (free == row.length) {
            return true;
        }
        // try each value of that parameter in turn; the first value that leads to a valid row wins
        boolean found = false;
        for (String v : values.get(free)) {
            assigned.put(names.get(free), v);
            if (satisfiable(row, assigned, free + 1)) {
                found = true;
                break;
            }
        }
        assigned.remove(names.get(free));
        return found;
    }

    private Map<String, String> asMap(String[] row) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < row.length; i++) {
            if (row[i] != null) {
                m.put(names.get(i), row[i]);
            }
        }
        return m;
    }

    /** All ways to choose r of the parameters 0..n-1, in index order. */
    private static List<int[]> parameterSubsets(int n, int r) {
        List<int[]> out = new ArrayList<>();
        int[] idx = new int[r];
        for (int i = 0; i < r; i++) {
            idx[i] = i;
        }
        if (r > n) {
            return out;
        }
        while (true) {
            out.add(idx.clone());
            int i = r - 1;
            while (i >= 0 && idx[i] == n - r + i) {
                i--;
            }
            if (i < 0) {
                return out;
            }
            idx[i]++;
            for (int j = i + 1; j < r; j++) {
                idx[j] = idx[j - 1] + 1;
            }
        }
    }
}
