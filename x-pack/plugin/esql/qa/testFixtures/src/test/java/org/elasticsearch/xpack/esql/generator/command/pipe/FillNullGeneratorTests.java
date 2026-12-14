/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.generator.command.pipe;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.EsqlQueryGenerator;
import org.elasticsearch.xpack.esql.generator.GenerationContext;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator.CommandDescription;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator.ValidationResult;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.generator.command.CommandGenerator.EMPTY_DESCRIPTION;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * Deterministic coverage for {@link FillNullGenerator}: the comparative invariant in {@link FillNullGenerator#validateOutput}
 * (a type-matched targeted fill must leave no null in the filled columns), and the shapes {@link FillNullGenerator#generate}
 * produces. The invariant is asserted on the result alone, so these tests build the result directly rather than running a
 * query, which keeps them independent of the generative framework's non-deterministic row order and truncation.
 */
public class FillNullGeneratorTests extends ESTestCase {

    private static final List<Column> SCHEMA = List.of(column("a", "integer"), column("b", "keyword"));
    private static final GenerationContext ALL_CAPABILITIES = GenerationContext.root(Set.of(), capability -> true);

    private static final String UNMAPPED_FIELDS = "_unmapped_fields";

    public void testValueTargetedFillLeavingANullFailsValidation() {
        CommandDescription command = valueTargeted("a");
        // Column "a" holds a null after a FILLNULL that targeted it with a type-matched value: that must fail. The null is in a row
        // where the input had none, so only a check of the result alone, not of the rows that were null in the input, catches it.
        List<List<Object>> before = List.of(Arrays.asList(5, "x"), Arrays.asList(7, "y"));
        List<List<Object>> after = List.of(Arrays.asList(5, "x"), Arrays.asList(null, "y"));

        ValidationResult result = FillNullGenerator.INSTANCE.validateOutput(List.of(), command, SCHEMA, before, SCHEMA, after);

        assertFalse(result.success());
        assertThat(result.errorMessage(), containsString("left a null in filled column [a]"));
    }

    public void testValueTargetedFillWithoutNullsPassesValidation() {
        CommandDescription command = valueTargeted("a");
        // Column "b" was not targeted, so a null left in it must not fail validation.
        List<List<Object>> before = List.of(Arrays.asList(null, null), Arrays.asList(5, "y"));
        List<List<Object>> after = List.of(Arrays.asList(0, null), Arrays.asList(5, "y"));

        ValidationResult result = FillNullGenerator.INSTANCE.validateOutput(List.of(), command, SCHEMA, before, SCHEMA, after);

        assertTrue(result.errorMessage(), result.success());
    }

    public void testDefaultTargetedFillIsNotHeldToTheNoNullInvariant() {
        // DEFAULT can leave nulls (types with no default), so a leftover null must not fail validation. A datetime has no default,
        // so the null in "d" is one that DEFAULT really leaves behind.
        List<Column> schema = List.of(column("d", "datetime"), column("b", "keyword"));
        CommandDescription command = new CommandDescription(
            FillNullGenerator.FILL_NULL,
            FillNullGenerator.INSTANCE,
            " | fillnull DEFAULT ON d",
            Map.of(FillNullGenerator.FILLED_FIELDS, List.of("d"), FillNullGenerator.HAS_FILL_VALUE, false)
        );
        List<List<Object>> before = List.of(Arrays.asList(null, "x"));
        List<List<Object>> after = List.of(Arrays.asList(null, "x"));

        ValidationResult result = FillNullGenerator.INSTANCE.validateOutput(List.of(), command, schema, before, schema, after);

        assertTrue(result.errorMessage(), result.success());
    }

    public void testAllFieldsFillIsNotHeldToTheNoNullInvariant() {
        // ON * fills only the compatible columns, so a leftover null must not fail validation. The value 0 does not fit a keyword,
        // so the null in "k" is one that "0 ON *" really leaves behind.
        List<Column> schema = List.of(column("a", "integer"), column("k", "keyword"));
        CommandDescription command = new CommandDescription(
            FillNullGenerator.FILL_NULL,
            FillNullGenerator.INSTANCE,
            " | fillnull 0 ON *",
            Map.of(FillNullGenerator.ALL_FIELDS, Boolean.TRUE)
        );
        List<List<Object>> before = List.of(Arrays.asList(1, null));
        List<List<Object>> after = List.of(Arrays.asList(1, null));

        ValidationResult result = FillNullGenerator.INSTANCE.validateOutput(List.of(), command, schema, before, schema, after);

        assertTrue(result.errorMessage(), result.success());
    }

    public void testEmptyDescriptionValidatesOk() {
        List<List<Object>> rows = List.of(Arrays.asList(null, "x"));
        assertTrue(FillNullGenerator.INSTANCE.validateOutput(List.of(), EMPTY_DESCRIPTION, SCHEMA, rows, SCHEMA, rows).success());
    }

    public void testGeneratedShapesAreConsistent() {
        // generate() is a no-op unless FILLNULL is enabled (it is snapshot-only until the command is released), so this
        // case only has shapes to assert on a snapshot build. The validateOutput cases above build the command by hand and
        // run everywhere.
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        List<Column> previousOutput = List.of(
            column("i", "integer"),
            column("k", "keyword"),
            column("b", "boolean"),
            column("d", "datetime"),
            column("ip_addr", "ip"),
            column("v", "version")
        );
        int allFields = 0;
        int valueTargeted = 0;
        int defaultTargeted = 0;
        for (int iter = 0; iter < 2000; iter++) {
            CommandDescription command = FillNullGenerator.INSTANCE.generate(List.of(), previousOutput, null, null, ALL_CAPABILITIES);
            if (command == EMPTY_DESCRIPTION) {
                continue;
            }
            assertThat(command.commandString(), startsWith(" | fillnull"));
            if (Boolean.TRUE.equals(command.context().get(FillNullGenerator.ALL_FIELDS))) {
                allFields++;
                assertThat(command.commandString(), containsString(" ON *"));
                assertNull(command.context().get(FillNullGenerator.FILLED_FIELDS));
            } else {
                assertThat(command.context().get(FillNullGenerator.FILLED_FIELDS), instanceOf(List.class));
                List<?> filled = (List<?>) command.context().get(FillNullGenerator.FILLED_FIELDS);
                assertFalse(filled.isEmpty());
                // The context holds the concrete columns the targets select, which a pattern is expanded to: the validator looks them up
                // by name, so a pattern kept as text would silently skip its columns.
                assertThat(command.commandString(), filled, containsInAnyOrder(selectedColumns(command, previousOutput).toArray()));
                // Classified by the fill operand: a string value may spell DEFAULT, as in fillnull "DEFAULT" ON k.
                if (Boolean.TRUE.equals(command.context().get(FillNullGenerator.HAS_FILL_VALUE))) {
                    valueTargeted++;
                    assertThat(command.commandString(), fillOperand(command), not(equalTo("DEFAULT")));
                } else {
                    defaultTargeted++;
                    assertThat(command.commandString(), fillOperand(command), equalTo("DEFAULT"));
                }
            }
        }
        assertThat(allFields, greaterThan(0));
        assertThat(valueTargeted, greaterThan(0));
        assertThat(defaultTargeted, greaterThan(0));
    }

    /**
     * The {@code _unmapped_fields} column that {@code LOAD_ALL} produces cannot be touched by a command, so a {@code FILLNULL}
     * that targets it - by name, or through a bare pattern that only covers it - fails the query (elastic/elasticsearch#162182).
     * {@link FillNullGenerator} must therefore never target it. This drives the generator with an eligible column that shares
     * {@code _unmapped_fields}' prefix (so a careless prefix expansion would catch it) and asserts that, across many runs, it is
     * filled neither by name nor by a covering pattern, while ordinary columns are still filled both ways and {@code ON *} is
     * still generated. Without the generator's exclusion filter this test fails.
     */
    public void testTargetedFillNeverTouchesTheUnmappedFieldsColumn() {
        assumeTrue("FILLNULL is snapshot-only", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        List<Column> previousOutput = List.of(
            column("emp_no", "integer"),
            column("_unmapped_count", "keyword"),   // eligible, shares the "_unmapped" prefix with _unmapped_fields
            column(UNMAPPED_FIELDS, DataType.SOURCE.outputType())
        );
        int onStar = 0;
        int namedEligible = 0;
        int patternEmitted = 0;
        for (int iter = 0; iter < 2000; iter++) {
            CommandDescription command = FillNullGenerator.INSTANCE.generate(List.of(), previousOutput, null, null, ALL_CAPABILITIES);
            if (command == EMPTY_DESCRIPTION) {
                continue;
            }
            for (String target : targets(command)) {
                if (target.equals("*")) {
                    onStar++;
                } else if (target.endsWith("*")) {
                    patternEmitted++;
                    String prefix = EsqlQueryGenerator.unquote(target.substring(0, target.length() - 1));
                    assertFalse(
                        "pattern [" + target + "] covers " + UNMAPPED_FIELDS + ": " + command.commandString(),
                        UNMAPPED_FIELDS.startsWith(prefix)
                    );
                } else {
                    assertNotEquals(command.commandString(), UNMAPPED_FIELDS, EsqlQueryGenerator.unquote(target));
                    namedEligible++;
                }
            }
        }
        assertThat("no ON * generated", onStar, greaterThan(0));
        assertThat("no eligible column filled by name", namedEligible, greaterThan(0));
        assertThat("no prefix pattern generated", patternEmitted, greaterThan(0));
    }

    /** The fill value or {@code DEFAULT} between {@code fillnull} and {@code ON} in a {@code | fillnull <operand> ON <targets>} command. */
    private static String fillOperand(CommandDescription command) {
        String prefix = " | fillnull ";
        assertThat(command.commandString(), startsWith(prefix));
        int on = command.commandString().lastIndexOf(" ON ");
        assertThat(command.commandString(), on, greaterThan(prefix.length() - 1));
        return command.commandString().substring(prefix.length(), on);
    }

    /** The concrete columns of {@code columns} that the targets of {@code command} select: a name is itself, a pattern its matches. */
    private static List<String> selectedColumns(CommandDescription command, List<Column> columns) {
        List<String> selected = new ArrayList<>();
        for (String target : targets(command)) {
            if (target.endsWith("*")) {
                String prefix = EsqlQueryGenerator.unquote(target.substring(0, target.length() - 1));
                columns.stream().map(Column::name).filter(n -> n.startsWith(prefix)).distinct().forEach(selected::add);
            } else {
                selected.add(EsqlQueryGenerator.unquote(target));
            }
        }
        return selected;
    }

    /** The comma-separated targets after {@code ON} in a {@code | fillnull <value> ON <targets>} command. */
    private static List<String> targets(CommandDescription command) {
        int on = command.commandString().lastIndexOf(" ON ");
        assertThat(command.commandString(), on, greaterThan(0));
        return List.of(command.commandString().substring(on + " ON ".length()).trim().split(", "));
    }

    private static CommandDescription valueTargeted(String field) {
        return new CommandDescription(
            FillNullGenerator.FILL_NULL,
            FillNullGenerator.INSTANCE,
            " | fillnull 0 ON " + field,
            Map.of(FillNullGenerator.FILLED_FIELDS, List.of(field), FillNullGenerator.HAS_FILL_VALUE, true)
        );
    }

    private static Column column(String name, String type) {
        return new Column(name, type, List.of());
    }
}
