/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.generator.command;

import org.elasticsearch.xpack.esql.CsvTestsDataLoader;
import org.elasticsearch.xpack.esql.LoadAllFromLoad;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.EsqlQueryGenerator;
import org.elasticsearch.xpack.esql.generator.GenerationContext;
import org.elasticsearch.xpack.esql.generator.LookupIdx;
import org.elasticsearch.xpack.esql.generator.QueryExecutor;
import org.elasticsearch.xpack.esql.generator.command.source.FromGenerator;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.esql.generator.FunctionGenerator.isUnmappedFieldsEnabled;

/**
 * Implement this if you want to your command to be tested by the random query generator.
 * Then add it to the right list in {@link EsqlQueryGenerator}
 * <p>
 * The i
 */
public interface CommandGenerator {

    /**
     * @param commandName   the name of the command that is being generated
     * @param commandString the full command string, including the "|"
     * @param context       additional information that could be useful for output validation.
     *                      This will be passed to validateOutput after the query execution, together with the query output
     */
    record CommandDescription(String commandName, CommandGenerator generator, String commandString, Map<String, Object> context) {}

    record QuerySchema(
        List<String> baseIndices,
        List<LookupIdx> lookupIndices,
        Collection<CsvTestsDataLoader.EnrichConfig> enrichPolicies,
        Set<String> viewNames
    ) {}

    record ValidationResult(boolean success, String errorMessage) {}

    CommandDescription EMPTY_DESCRIPTION = new CommandDescription("<empty>", new CommandGenerator() {
        @Override
        public CommandDescription generate(
            List<CommandDescription> previousCommands,
            List<Column> previousOutput,
            QuerySchema schema,
            QueryExecutor executor,
            GenerationContext context
        ) {
            return EMPTY_DESCRIPTION;
        }

        @Override
        public ValidationResult validateOutput(
            List<CommandDescription> previousCommands,
            CommandDescription command,
            List<Column> previousColumns,
            List<List<Object>> previousOutput,
            List<Column> columns,
            List<List<Object>> output
        ) {
            return VALIDATION_OK;
        }
    }, "", Map.of());

    ValidationResult VALIDATION_OK = new ValidationResult(true, null);

    /**
     * Implement this method to generate a command, that will be appended to an existing query and then executed.
     * See also {@link CommandDescription}
     *
     * @param previousCommands the list of the previous commands in the query
     * @param previousOutput   the output returned by the query so far.
     * @param schema           The columns returned by the query so far. It contains name and type information for each column.
     * @param executor
     * @param context          generation-time state (e.g. subquery nesting depth). Generators that recurse into
     *                         {@link EsqlQueryGenerator#generatePipeline} must forward (or derive a child of) this value.
     * @return All the details about the generated command. See {@link CommandDescription}.
     * If something goes wrong and for some reason you can't generate a command, you should return {@link CommandGenerator#EMPTY_DESCRIPTION}
     */
    CommandDescription generate(
        List<CommandDescription> previousCommands,
        List<Column> previousOutput,
        QuerySchema schema,
        QueryExecutor executor,
        GenerationContext context
    );

    /**
     * This will be invoked after the query execution.
     * You are expected to put validation logic in here.
     *
     * @param previousCommands The list of commands before the last generated one.
     * @param command          The description of the command you just generated.
     *                         It also contains the context information you stored during command generation.
     * @param previousColumns  The output schema of the original query (without last generated command).
     *                         It contains name and type information for each column, see {@link Column}
     * @param previousOutput   The output of the original query (without last generated command), as a list (rows) of lists (columns) of values
     * @param columns          The output schema of the full query (WITH last generated command).
     * @param output           The output of the full query (WITH last generated command), as a list (rows) of lists (columns) of values
     * @return The result of the output validation. If the validation succeeds, you should return {@link CommandGenerator#VALIDATION_OK}.
     * Also, if for some reason you can't validate the output, just return {@link CommandGenerator#VALIDATION_OK}; for a command, having a generator without
     * validation is much better than having no generator at all.
     */
    ValidationResult validateOutput(
        List<CommandDescription> previousCommands,
        CommandDescription command,
        List<Column> previousColumns,
        List<List<Object>> previousOutput,
        List<Column> columns,
        List<List<Object>> output
    );

    /**
     * The columns without the {@code _unmapped_fields} column that {@code unmapped_fields="load_all"} adds.
     * That column always stays last, after the columns a command adds, so a validator that expects "previous columns, then the
     * columns this command adds" has to compare both sides without it. Without that column the list is returned as is.
     */
    static List<Column> withoutUnmappedFieldsColumn(List<Column> columns) {
        return columns.stream().filter(c -> LoadAllFromLoad.UNMAPPED_FIELDS_COLUMN.equals(c.name()) == false).toList();
    }

    /**
     * The columns without the {@code <no-fields>} placeholder, which a query that selects no field returns. A command that appends
     * columns drops the placeholder, so it is not one of the previous columns the appended ones follow.
     */
    static List<Column> withoutNoFieldsColumn(List<Column> columns) {
        return columns.stream().filter(c -> Analyzer.NO_FIELDS_NAME.equals(c.name()) == false).toList();
    }

    /**
     * Validates the output of a command that appends a fixed set of columns, named {@code prefix.<field>}, to its input columns:
     * the previous columns come first, unchanged and in order, followed by the appended ones. The {@code _unmapped_fields} column
     * that {@code unmapped_fields="load_all"} adds is left out on both sides, see {@link #withoutUnmappedFieldsColumn}.
     *
     * @param previousCommands the commands before this one, see {@link #undoFlattenedSubfieldMoves}
     * @param command          this command
     * @param commandName      the command's name, used in the messages
     * @param prefix           the prefix of the appended columns
     * @param outputFields     the appended columns without the prefix, in output order, mapped to their types
     */
    static ValidationResult validateAppendedColumns(
        List<CommandDescription> previousCommands,
        CommandDescription command,
        String commandName,
        String prefix,
        Map<String, String> outputFields,
        List<Column> previousOutputColumns,
        List<Column> outputColumns
    ) {
        List<Column> previousColumns = withoutNoFieldsColumn(withoutUnmappedFieldsColumn(previousOutputColumns));
        List<Column> columns = undoFlattenedSubfieldMoves(
            previousCommands,
            command,
            previousColumns,
            withoutUnmappedFieldsColumn(outputColumns)
        );

        int expectedColumns = outputFields.size();
        int expectedTotal = previousColumns.size() + expectedColumns;
        if (columns.size() != expectedTotal) {
            return new ValidationResult(
                false,
                "Expecting ["
                    + expectedTotal
                    + "] columns ("
                    + previousColumns.size()
                    + " previous + "
                    + expectedColumns
                    + " "
                    + commandName
                    + "), got ["
                    + columns.size()
                    + "]"
            );
        }

        var it = columns.iterator();
        int pos = 0;

        // Previous columns must appear first, in order, with the same name and type
        for (Column prev : previousColumns) {
            if (it.hasNext() == false) {
                return new ValidationResult(false, "Missing previous column [" + prev.name() + "] in output");
            }
            Column actual = it.next();
            pos++;
            if (actual.name().equals(prev.name()) == false) {
                return new ValidationResult(
                    false,
                    "At position " + pos + ": expected column [" + prev.name() + "], got [" + actual.name() + "]"
                );
            }
            if (actual.type().equals(prev.type()) == false) {
                return new ValidationResult(
                    false,
                    "Column [" + prev.name() + "] type changed from [" + prev.type() + "] to [" + actual.type() + "]"
                );
            }
        }

        // The appended columns must follow, in order, with the correct name and type
        for (Map.Entry<String, String> e : outputFields.entrySet()) {
            String expectedName = prefix + "." + e.getKey();
            String expectedType = e.getValue();
            if (it.hasNext() == false) {
                return new ValidationResult(
                    false,
                    "Missing " + commandName + " column [" + expectedName + "] (expected type [" + expectedType + "])"
                );
            }
            Column actual = it.next();
            pos++;
            if (actual.name().equals(expectedName) == false) {
                return new ValidationResult(
                    false,
                    "At position " + pos + ": expected " + commandName + " column [" + expectedName + "], got [" + actual.name() + "]"
                );
            }
            if (actual.type().equals(expectedType) == false) {
                return new ValidationResult(
                    false,
                    commandName + " column [" + expectedName + "] expected type [" + expectedType + "], got [" + actual.type() + "]"
                );
            }
        }

        return VALIDATION_OK;
    }

    static ValidationResult expectSameRowCount(
        List<CommandDescription> previousCommands,
        List<List<Object>> previousOutput,
        List<List<Object>> output
    ) {

        // ES|QL is quite non-deterministic in this sense, we can't guarantee it for now
        // if (output.size() != previousOutput.size()) {
        // return new ValidationResult(false, "Expecting [" + previousOutput.size() + "] rows, but got [" + output.size() + "]");
        // }

        return VALIDATION_OK;
    }

    static ValidationResult expectSameColumns(
        List<CommandDescription> previousCommands,
        CommandDescription command,
        List<Column> previousColumns,
        List<Column> columns
    ) {

        if (isUnmappedFieldsEnabled(previousCommands)) {
            return VALIDATION_OK;
        }

        // known bug https://github.com/elastic/elasticsearch/issues/121741
        previousColumns = previousColumns.stream().filter(x -> x.name().contains("<all-fields-projected>") == false).toList();
        columns = columns.stream().filter(x -> x.name().contains("<all-fields-projected>") == false).toList();

        if (previousColumns.size() != columns.size()) {
            List<String> prevNames = previousColumns.stream().map(Column::name).toList();
            List<String> newNames = columns.stream().map(Column::name).toList();
            return new ValidationResult(
                false,
                "Expecting " + previousColumns.size() + " columns [" + prevNames + "], got " + columns.size() + " [" + newNames + "]"
            );
        }

        columns = undoFlattenedSubfieldMoves(previousCommands, command, previousColumns, columns);
        List<String> prevColNames = previousColumns.stream().map(Column::name).toList();
        List<String> newColNames = columns.stream().map(Column::name).toList();
        if (prevColNames.equals(newColNames) == false) {
            return new ValidationResult(
                false,
                "Expecting the following columns [" + String.join(", ", prevColNames) + "], got [" + String.join(", ", newColNames) + "]"
            );
        }

        return VALIDATION_OK;
    }

    /**
     * Puts the subquery columns that a command moved next to their {@code flattened} parent, such as {@code attributes.host} next
     * to {@code attributes}, back where {@code previousColumns} has them. Naming such a column moves it there, so only the columns
     * that {@code command} writes out are put back, see {@link #mentionsColumn}. Returns {@code columns} unchanged for a query without
     * a subquery, and when the two lists differ in any other way.
     * This looks like https://github.com/elastic/elasticsearch/issues/170923: a sub-field that the query names is added to every
     * index that has the flattened parent.
     * TODO: remove this once that issue is fixed.
     */
    static List<Column> undoFlattenedSubfieldMoves(
        List<CommandDescription> previousCommands,
        CommandDescription command,
        List<Column> previousColumns,
        List<Column> columns
    ) {
        if (previousCommands == null || previousCommands.isEmpty()) {
            return columns;
        }
        if (previousCommands.get(0).context().get(FromGenerator.SUBQUERY_COLUMNS) instanceof Map<?, ?> subqueryColumns) {
            Map<String, Column> byName = new LinkedHashMap<>();
            columns.forEach(c -> byName.put(c.name(), c));
            // The previous columns in their previous order, then the ones the command appended
            List<Column> restored = new ArrayList<>(columns.size());
            for (Column previous : previousColumns) {
                Column column = byName.remove(previous.name());
                if (column == null) {
                    return columns;
                }
                restored.add(column);
            }
            restored.addAll(byName.values());
            if (restored.size() != columns.size()) {
                return columns;
            }

            Set<String> flattened = columns.stream()
                .filter(c -> "flattened".equals(c.type()))
                .map(Column::name)
                .collect(Collectors.toSet());
            Set<String> moved = new HashSet<>();
            for (int i = 0; i < columns.size(); i++) {
                String name = columns.get(i).name();
                if (subqueryColumns.containsKey(name)
                    && mentionsColumn(command.commandString(), name)
                    && followsFlattenedParent(columns, i, flattened)
                    && followsFlattenedParent(restored, restored.indexOf(columns.get(i)), flattened) == false) {
                    moved.add(name);
                }
            }
            if (moved.isEmpty() == false && withoutNames(columns, moved).equals(withoutNames(restored, moved))) {
                return restored;
            }
        }
        return columns;
    }

    /** Whether {@code query} writes out the column {@code name}, and not only a longer name that starts or ends with it. */
    public static boolean mentionsColumn(String query, String name) {
        return Pattern.compile("(?<![\\w.@])" + Pattern.quote(name) + "(?![\\w.])").matcher(query).find();
    }

    /** Whether the column at {@code index} comes right after its flattened parent, or after other subfields of that parent. */
    private static boolean followsFlattenedParent(List<Column> columns, int index, Set<String> flattened) {
        String name = columns.get(index).name();
        for (int dot = name.indexOf('.'); dot >= 0; dot = name.indexOf('.', dot + 1)) {
            String parent = name.substring(0, dot);
            if (flattened.contains(parent)) {
                int i = index - 1;
                while (i >= 0 && columns.get(i).name().startsWith(parent + ".")) {
                    i--;
                }
                if (i >= 0 && columns.get(i).name().equals(parent)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static List<Column> withoutNames(List<Column> columns, Set<String> excluded) {
        return columns.stream().filter(c -> excluded.contains(c.name()) == false).toList();
    }

    /**
     * The command doesn't have to produce LESS columns than the previous query
     */
    static ValidationResult expectAtLeastSameNumberOfColumns(List<Column> previousColumns, List<Column> columns) {
        // known bug https://github.com/elastic/elasticsearch/issues/121741
        previousColumns = previousColumns.stream().filter(x -> x.name().contains("<all-fields-projected>") == false).toList();
        columns = columns.stream().filter(x -> x.name().contains("<all-fields-projected>") == false).toList();

        if (previousColumns.size() > columns.size()) {
            return new ValidationResult(false, "Expecting at least [" + previousColumns.size() + "] columns, got [" + columns.size() + "]");
        }

        return VALIDATION_OK;
    }
}
