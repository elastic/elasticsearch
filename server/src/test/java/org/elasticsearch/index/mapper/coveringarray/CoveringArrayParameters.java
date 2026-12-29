/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.coveringarray;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.test.coveringarray.CoveringArray;
import org.elasticsearch.test.coveringarray.CoveringArray.Parameter;
import org.elasticsearch.test.coveringarray.CoveringArray.Row;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * The tables, the parameters of each table, the rule that excludes their invalid pairs, and the rows every test class of this package
 * runs. {@link #COMMON} holds the parameters every index mode accepts. Parameters only some modes accept can be defined in a list of
 * their own, like {@link #STRICT_COLUMNAR}. {@link #of} combines the lists that apply to a mode and removes the values it does not accept.
 */
final class CoveringArrayParameters {

    /**
     * Not a valid ES value: the parameter is left out of the mapping, so ES picks the value (its default or the matching index setting). A
     * parameter has it only when leaving the parameter out behaves unlike each of its values.
     */
    static final String ABSENT = "absent";

    static final Set<String> IGNORE_MALFORMED_TYPES = Set.of(
        "long",
        "integer",
        "short",
        "byte",
        "double",
        "float",
        "half_float",
        "boolean",
        "date",
        "date_nanos",
        "ip"
    );

    /** The index modes the suite runs with. Each index mode, with each source mode it supports, has its own covering array. */
    private static final List<IndexMode> INDEX_MODES = List.of(IndexMode.LOGSDB_COLUMNAR);

    private static final List<Parameter> COMMON = List.of(
        // type comes first because every constraint depends on it, then the field parameters that constraints refer to
        Parameter.of(
            "type",
            "keyword",
            "long",
            "integer",
            "short",
            "byte",
            "double",
            "float",
            "half_float",
            "boolean",
            "date",
            "date_nanos",
            "ip",
            "text"
        ),
        // absent takes index.ignore_malformed
        Parameter.of("field.ignore_malformed", ABSENT, "true", "false"),
        Parameter.of("null_value", ABSENT, "set"),
        // absent takes index.ignore_above; both are inert in strict columnar (Mapper.IgnoreAbove.isNoOp), so longer values must read back
        Parameter.of("field.ignore_above", ABSENT, "3"),
        Parameter.of("index.sort", "default", "asc", "desc"),
        Parameter.of("index.sort.mode", "min", "max"),
        Parameter.of("index.sort.missing", "_first", "_last"),
        Parameter.of("multi_field", "none", "keyword"),
        // leaving it out means true; strict columnar replaces these values, see of()
        Parameter.of("root_dynamic", "true", "false", "strict", "runtime"),
        // absent takes the inverse of index.index_disabled_by_default (FieldMapper#defaultIndexed)
        Parameter.of("field.index", ABSENT, "true", "false"),
        Parameter.of("index.ignore_malformed", "true", "false"),
        // 8191 is the default in logsdb modes
        Parameter.of("index.ignore_above", "3", "8191"),
        Parameter.of("index.index_disabled_by_default", "true", "false"),
        Parameter.of("doc_values_skipper", "true", "false"),
        Parameter.of("columnar_id_mode", "true", "false"),
        Parameter.of("auto_text", "false", "true"),
        Parameter.of("codec", "best_compression", "default", "legacy_best_compression", "legacy_default", "lucene_default"),
        // the field lives under an object whose dynamic is the value, or is left out so it takes the root's; none puts it at the root
        Parameter.of("subobject_dynamic", "none", ABSENT, "true", "false", "strict", "runtime"),
        // "merged": every document is flushed to its own segment and the segments are force-merged into one before reading
        Parameter.of("segments", "one", "merged")
    );

    private static final List<Parameter> STRICT_COLUMNAR = Stream.concat(
        Stream.of(
            Parameter.of("field.multi_value", ABSENT, "true", "false"),
            Parameter.of("field.nullability", ABSENT, "true", "false"),
            Parameter.of("field.on_failure", ABSENT, "fail", "ignore"),
            Parameter.of("index.multi_value", "true", "false"),
            Parameter.of("index.nullability", "true", "false"),
            Parameter.of("index.on_failure", "fail", "ignore")
        ),
        // true stores long fields as ColumNAR columns, false as sorted-numeric doc values; the setting exists only while its flag is on
        IndexSettings.BINARY_NUMERIC_DOC_VALUES_FEATURE_FLAG.isEnabled()
            ? Stream.of(Parameter.of("index.binary_numeric_doc_values", "true", "false"))
            : Stream.empty()
    ).toList();

    private CoveringArrayParameters() {}

    /**
     * One test case per row of every table, with the row as its only argument. Each table is generated on its own, with its index mode
     * and source mode as the first two parameters, one value each, so every row starts with them and the test name states them. The
     * strength defaults to 4 and can be changed with {@code -Dtests.covering.strength}. Under {@code -Dtests.iters} there are no rows if
     * the strength is not given.
     */
    static Iterable<Object[]> rows() {
        // the pull request flakiness job runs a changed class with -Dtests.iters=25, four times: at strength 4 the parity test names alone
        // fill the test heap and the runs take hours, and a lower strength repeats rows CI never runs. That job reports no tests as a hang.
        if (System.getProperty("tests.covering.strength") == null && System.getProperty("tests.iters") != null) {
            return List.of();
        }
        int strength = Integer.parseInt(System.getProperty("tests.covering.strength", "4"));
        List<Object[]> args = new ArrayList<>();
        for (IndexMode indexMode : INDEX_MODES) {
            for (SourceFieldMapper.Mode sourceMode : indexMode.supportedSourceModes()) {
                List<Parameter> parameters = new ArrayList<>();
                parameters.add(Parameter.of("index_mode", indexMode.getName()));
                parameters.add(Parameter.of("source_mode", sourceMode.name().toLowerCase(Locale.ROOT)));
                parameters.addAll(of(indexMode));
                for (Row row : CoveringArray.generate(parameters, strength, CoveringArrayParameters::typeAcceptsParameters)) {
                    args.add(new Object[] { row });
                }
            }
        }
        return args;
    }

    /** The parameters of every table of this index mode, whatever its source mode, in the order the rows are generated in. */
    private static List<Parameter> of(IndexMode indexMode) {
        return switch (indexMode) {
            case LOGSDB_COLUMNAR -> {
                // only strict columnar accepts the doc_values parameters (DocValuesParameter#checkTopLevelParse)
                List<Parameter> parameters = Stream.concat(COMMON.stream(), STRICT_COLUMNAR.stream()).toList();

                // runtime is rejected (ObjectMapper), false is accepted but ignored (CoveringArrayField#siblingDynamic)
                parameters = withValues(parameters, "root_dynamic", List.of("true", "false", "strict"));

                yield withValues(parameters, "subobject_dynamic", List.of("none", ABSENT, "true", "false", "strict"));
            }
            default -> throw new IllegalArgumentException("no parameters for index mode [" + indexMode + "] yet");
        };
    }

    /** Replaces the values of one parameter, keeping its place in the list. */
    private static List<Parameter> withValues(List<Parameter> parameters, String name, List<String> values) {
        return parameters.stream().map(p -> p.name().equals(name) ? new Parameter(name, values) : p).toList();
    }

    /**
     * The rule of every table: excludes the mapping parameters a field type does not accept, which the mapping parser rejects in every
     * index mode, and the index sort on a type ES cannot sort an index by. A check that depends on the mode would take the index mode as
     * an argument.
     */
    private static boolean typeAcceptsParameters(Map<String, String> row) {
        String type = row.get("type");
        if (type == null) {
            return true;
        }
        String ignoreMalformed = row.get("field.ignore_malformed");
        if (("true".equals(ignoreMalformed) || "false".equals(ignoreMalformed)) && IGNORE_MALFORMED_TYPES.contains(type) == false) {
            return false;
        }
        if ("set".equals(row.get("null_value")) && type.equals("text")) {
            return false;
        }
        // an index sort on half_float fails with "invalid index sort field" (IndexSortConfig#validateIndexSortField; see #72741)
        String sort = row.get("index.sort");
        if (sort != null && sort.equals("default") == false && type.equals("half_float")) {
            return false;
        }
        return ABSENT.equals(row.getOrDefault("field.ignore_above", ABSENT)) || type.equals("keyword");
    }
}
