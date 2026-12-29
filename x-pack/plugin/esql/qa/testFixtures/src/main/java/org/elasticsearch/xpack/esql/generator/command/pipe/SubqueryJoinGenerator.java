/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.generator.command.pipe;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.generator.AllowedGeneratorFailureException;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.EsqlQueryGenerator;
import org.elasticsearch.xpack.esql.generator.GenerationContext;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.QueryExecutor;
import org.elasticsearch.xpack.esql.generator.SubqueryGenerator;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator;
import org.elasticsearch.xpack.esql.generator.command.source.FromGenerator;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.ProjectAwayColumns;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsAttribute;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.test.ESTestCase.randomBoolean;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.elasticsearch.test.ESTestCase.randomIntBetween;
import static org.elasticsearch.test.ESTestCase.randomSubsetOf;
import static org.elasticsearch.xpack.esql.generator.EsqlQueryGenerator.quote;

/**
 * Generates field-list joins against an independently generated pipeline or a bare index. Prefer shared names so that
 * related inputs can actually match, but also exercise unrelated schemas by aliasing compatible left columns.
 */
public class SubqueryJoinGenerator implements CommandGenerator {

    public static final CommandGenerator INSTANCE = new SubqueryJoinGenerator();
    public static final String SUBQUERY_JOIN = "subquery join";
    public static final String RIGHT_COLUMNS = "rightColumns";
    private static final String EXPECTED_COLUMNS = "expectedColumns";
    private static final String INNER_KEYS = "innerKeys";
    public static final String FLATTENED_FIELDS = "flattenedFields";
    private static final String FLATTENED = "flattened";

    @Override
    public CommandDescription generate(
        List<CommandDescription> previousCommands,
        List<Column> previousOutput,
        QuerySchema schema,
        QueryExecutor executor,
        GenerationContext context
    ) {
        // JOIN on a subquery is snapshot-only, and the bare JOIN and LEFT JOIN forms need their own capability.
        if (EsqlCapabilities.Cap.JOIN_ON_SUBQUERY_SHORT_FORMS.isEnabled() == false) {
            return EMPTY_DESCRIPTION;
        }
        if (context.isWithinASubquery()
            || schema.baseIndices().isEmpty()
            || previousOutput.stream().noneMatch(SubqueryJoinGenerator::usable)) {
            return EMPTY_DESCRIPTION;
        }
        List<String> leftFlattened = leftFlattenedFields(previousCommands, executor);
        if (randomBoolean()) {
            var subquery = SubqueryGenerator.build(context, schema, executor);
            List<String> flattened = withFlattenedFields(leftFlattened, subquery.sourceSchema());
            return joinSubquery(previousOutput, subquery.queryText(), subquery.outputSchema(), flattened);
        }
        String index = previousCommands.isEmpty() == false
            && previousCommands.getFirst().context().get(FromGenerator.FIRST_INDEX) instanceof String first
                ? first
                : randomFrom(schema.baseIndices());
        QueryExecuted probe = executor.execute("FROM " + index + " | LIMIT 0", 0);
        if (probe.exception() != null) {
            if (executor.isAllowedFailure(probe, List.of(), List.of())) {
                throw new AllowedGeneratorFailureException(probe.query(), probe.exception());
            }
            throw ExceptionsHelper.convertToRuntime(probe.exception());
        }
        List<String> flattened = withFlattenedFields(leftFlattened, probe.outputSchema());
        if (probe.outputSchema().stream().allMatch(SubqueryJoinGenerator::returnable)) {
            return join(previousOutput, index, probe.outputSchema(), flattened);
        }
        return joinSubquery(previousOutput, "FROM " + index, probe.outputSchema(), flattened);
    }

    /**
     * The flattened fields of the indices that the left side reads: the query's source and the right side of every earlier
     * JOIN, including one in the branch that FORK keeps. A sub-field that #170923 adds to one of them survives a DROP, RENAME
     * or KEEP of its flattened field, so the field is looked up in those indices, not in the current columns.
     */
    static List<String> leftFlattenedFields(List<CommandDescription> previousCommands, QueryExecutor executor) {
        if (previousCommands.isEmpty()) {
            return List.of();
        }
        QueryExecuted source = executor.execute(previousCommands.getFirst().commandString() + " | LIMIT 0", 0);
        // The source already ran as the first step. If it fails here anyway, a sub-field leaked to the left fails the column check.
        List<String> sourceFlattened = source.exception() == null ? flattenedFields(source.outputSchema()) : List.of();
        // Each earlier JOIN already holds the flattened fields of both of its sides.
        Stream<String> joinFlattened = previousCommands.stream()
            .flatMap(
                command -> ForkGenerator.FORK.equals(command.commandName())
                    ? ForkGenerator.keptBranchCommands(command).stream()
                    : Stream.of(command)
            )
            .filter(command -> SUBQUERY_JOIN.equals(command.commandName()))
            .flatMap(command -> ((List<?>) command.context().get(FLATTENED_FIELDS)).stream().map(String.class::cast));
        return Stream.concat(sourceFlattened.stream(), joinFlattened).distinct().toList();
    }

    /**
     * Adds the flattened fields of the right side's source, read before the right side drops or keeps any of its columns.
     */
    private static List<String> withFlattenedFields(List<String> leftFlattened, List<Column> rightSource) {
        return Stream.concat(leftFlattened.stream(), flattenedFields(rightSource).stream()).distinct().toList();
    }

    private static List<String> flattenedFields(List<Column> columns) {
        return columns.stream()
            .filter(
                column -> FLATTENED.equals(column.type()) || (column.originalTypes() != null && column.originalTypes().contains(FLATTENED))
            )
            .map(Column::name)
            .toList();
    }

    private CommandDescription joinSubquery(List<Column> left, String query, List<Column> right, List<String> flattened) {
        // Wildcard sources can be very wide and include columns a hash join cannot return, such as ranges.
        List<Column> projected = right.stream().filter(SubqueryJoinGenerator::returnable).toList();
        if (projected.isEmpty()) {
            return EMPTY_DESCRIPTION;
        }
        if (projected.size() > 8) {
            projected = randomSubsetOf(8, projected);
        }
        String keep = projected.stream().map(Column::name).map(EsqlQueryGenerator::quote).collect(Collectors.joining(", "));
        return join(left, "(" + query + " | KEEP " + keep + " | LIMIT 100)", projected, flattened);
    }

    /** Whether the column can be a JOIN key. */
    private static boolean usable(Column column) {
        DataType type = DataType.fromTypeName(column.type());
        return EsqlQueryGenerator.fieldCanBeUsed(column) && type != null && AbstractInSubqueryJoin.isSubqueryJoinUnsupported(type) == false;
    }

    /**
     * Whether the JOIN can return the right-side column. The right side of a JOIN never loads unmapped fields, so it has no
     * {@code _unmapped_fields} column to keep.
     */
    private static boolean returnable(Column column) {
        DataType type = DataType.fromTypeName(column.type());
        return EsqlQueryGenerator.fieldCanBeUsed(column)
            && EsqlQueryGenerator.isUnmappedFieldsColumn(column) == false
            && type != null
            && HashJoin.isSupportedPayloadType(type);
    }

    private static boolean compatible(Column left, Column right) {
        DataType l = DataType.fromTypeName(left.type());
        DataType r = DataType.fromTypeName(right.type());
        return l.noText() == r.noText() || (l.isNumeric() && r.isNumeric());
    }

    private CommandDescription join(List<Column> left, String target, List<Column> right, List<String> flattened) {
        List<Column> candidates = left.stream().filter(SubqueryJoinGenerator::usable).toList();
        Map<String, String> matches = new LinkedHashMap<>();
        for (Column column : right) {
            // The right side can return columns of types that cannot be keys
            if (usable(column) == false) {
                continue;
            }
            List<Column> compatible = candidates.stream().filter(c -> compatible(c, column)).toList();
            if (compatible.stream().anyMatch(c -> c.name().equals(column.name()))) {
                matches.put(column.name(), column.name());
            } else if (compatible.isEmpty() == false && left.stream().noneMatch(c -> c.name().equals(column.name()))) {
                matches.put(column.name(), randomFrom(compatible).name());
            }
        }
        if (matches.isEmpty()) {
            return EMPTY_DESCRIPTION;
        }

        List<String> keys = randomSubsetOf(randomIntBetween(1, Math.min(3, matches.size())), matches.keySet());
        List<String> expected = new ArrayList<>(left.stream().map(Column::name).toList());
        StringBuilder command = new StringBuilder();
        for (String key : keys) {
            String source = matches.get(key);
            if (source.equals(key) == false) {
                command.append(" | EVAL ").append(quote(key)).append(" = ").append(quote(source));
                expected.add(key);
            }
        }
        boolean inner = randomBoolean();
        String keyword = inner ? randomFrom("JOIN", "INNER JOIN") : randomFrom("LEFT JOIN", "LEFT OUTER JOIN");
        command.append(" | ").append(keyword).append(" ").append(target).append(" ON ");
        command.append(keys.stream().map(EsqlQueryGenerator::quote).collect(Collectors.joining(", ")));

        List<String> payload = right.stream().map(Column::name).filter(name -> keys.contains(name) == false).toList();
        expected.removeAll(payload);
        expected.addAll(payload);
        return new CommandDescription(
            SUBQUERY_JOIN,
            this,
            command.toString(),
            Map.of(RIGHT_COLUMNS, payload, EXPECTED_COLUMNS, expected, INNER_KEYS, inner ? keys : List.of(), FLATTENED_FIELDS, flattened)
        );
    }

    /**
     * A sub-field of a flattened field that the query names anywhere is added to every index with that flattened field, on
     * both sides of the JOIN. On the left it is an extra column. On the right it also replaces a left column of the same name,
     * which moves that column to the end. Only names that the query writes out count, so other extra columns still fail the check.
     * Remove this once https://github.com/elastic/elasticsearch/issues/170923 is fixed.
     */
    private static boolean isLeakedFlattenedSubField(String name, List<String> flattened, String query) {
        return flattened.stream().anyMatch(field -> name.startsWith(field + "."))
            && Pattern.compile("(?<![\\w.@])" + Pattern.quote(name) + "(?![\\w.])").matcher(query).find();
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
        if (command == EMPTY_DESCRIPTION) {
            return VALIDATION_OK;
        }
        List<String> actual = columns.stream().map(Column::name).toList();
        List<String> expected = ((List<?>) command.context().get(EXPECTED_COLUMNS)).stream().map(String.class::cast).toList();
        String query = Stream.concat(previousCommands.stream(), Stream.of(command))
            .map(CommandDescription::commandString)
            .collect(Collectors.joining());
        List<String> flattened = ((List<?>) command.context().get(FLATTENED_FIELDS)).stream().map(String.class::cast).toList();
        // The JOIN drops this placeholder: https://github.com/elastic/elasticsearch/issues/121741
        Predicate<String> placeholder = ProjectAwayColumns.ALL_FIELDS_PROJECTED::equals;
        // The JOIN may move the _unmapped_fields column of SET unmapped_fields="load_all", so only its presence is checked.
        String unmapped = UnmappedFieldsAttribute.ATTRIBUTE_NAME;
        Predicate<String> compared = name -> unmapped.equals(name) == false
            && placeholder.test(name) == false
            && isLeakedFlattenedSubField(name, flattened, query) == false;
        // A leaked sub-field only adds or moves a column, so every expected column must still be there.
        boolean missing = expected.stream().filter(placeholder.negate()).anyMatch(name -> actual.contains(name) == false);
        if (missing
            || expected.stream().filter(compared).toList().equals(actual.stream().filter(compared).toList()) == false
            || expected.contains(unmapped) != actual.contains(unmapped)) {
            return new ValidationResult(false, "Expected JOIN columns " + expected + ", got " + actual);
        }
        // Row counts can change between executions, but a null key can never match.
        for (Object key : (List<?>) command.context().get(INNER_KEYS)) {
            int position = actual.indexOf(key);
            if (output.stream().anyMatch(row -> row.get(position) == null)) {
                return new ValidationResult(false, "INNER JOIN returned a null key [" + key + "]");
            }
        }
        return VALIDATION_OK;
    }
}
