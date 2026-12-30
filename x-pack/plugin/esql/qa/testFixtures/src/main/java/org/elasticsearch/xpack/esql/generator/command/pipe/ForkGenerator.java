/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.generator.command.pipe;

import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.EsqlQueryGenerator;
import org.elasticsearch.xpack.esql.generator.GenerationContext;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.QueryExecutor;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator;
import org.elasticsearch.xpack.esql.generator.command.source.FromGenerator;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.elasticsearch.test.ESTestCase.randomIntBetween;

public class ForkGenerator implements CommandGenerator {

    public static final String FORK = "fork";
    public static final CommandGenerator INSTANCE = new ForkGenerator();

    /**
     * Context key for the {@code List<CommandDescription>} of the branch that the generated {@code WHERE _fork == "forkN"}
     * keeps. FORK is pruned down to that branch, so its commands precede everything after FORK just as if they were in
     * the outer pipeline, and placement rules that inspect the previous commands have to see them.
     */
    public static final String KEPT_BRANCH_COMMANDS = "keptBranchCommands";

    /**
     * The commands of the kept branch of a FORK command, or an empty list when none were recorded.
     */
    @SuppressWarnings("unchecked")
    public static List<CommandDescription> keptBranchCommands(CommandDescription fork) {
        Object commands = fork.context().get(KEPT_BRANCH_COMMANDS);
        return commands == null ? List.of() : (List<CommandDescription>) commands;
    }

    @Override
    public CommandDescription generate(
        List<CommandDescription> previousCommands,
        List<Column> previousOutput,
        QuerySchema schema,
        QueryExecutor executor,
        GenerationContext context
    ) {
        // FORK is only allowed once; skip if one was already generated.
        // ESQL also forbids FORK inside a subquery body ("FORK inside subquery is not supported").
        // FORK also fails with "FORK after subquery is not supported" whenever a UnionAll node appears
        // as a descendant in the plan. This covers both an embedded subquery in FROM and a wildcard
        // that matches both a view and regular indices (creating a BranchPlan). Both cases are
        // captured by the HAS_UNION_ALL flag set on the FROM command.
        if (context.isWithinASubquery()) {
            return EMPTY_DESCRIPTION;
        }
        StringBuilder completeCommand = new StringBuilder();
        for (CommandDescription command : previousCommands) {
            if (command.commandName().equals(FORK)) {
                return EMPTY_DESCRIPTION;
            }
            if (Boolean.TRUE.equals(command.context().get(FromGenerator.HAS_UNION_ALL))) {
                return EMPTY_DESCRIPTION;
            }

            completeCommand.append(command.commandString());
        }

        final int branchCount = randomIntBetween(2, 8);
        final int branchToRetain = randomIntBetween(1, branchCount);

        StringBuilder forkCmd = new StringBuilder(" | FORK ");
        List<CommandDescription> keptBranchCommands = List.of();
        for (int i = 0; i < branchCount; i++) {
            var expr = WhereGenerator.randomExpression(randomIntBetween(1, 2), previousOutput, previousCommands);
            if (expr == null) {
                expr = "true";
            }
            forkCmd.append(" (").append("where ").append(expr);

            var exec = new BranchExecutor(executor, previousOutput);

            var gen = new CommandGenerator() {
                @Override
                public CommandDescription generate(
                    List<CommandDescription> previousCommands,
                    List<Column> previousOutput,
                    QuerySchema schema,
                    QueryExecutor executor,
                    GenerationContext context
                ) {
                    return new CommandDescription(FORK, this, completeCommand.toString(), Map.of());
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
            };

            EsqlQueryGenerator.generatePipeline(3, gen, schema, exec, false, executor, context);
            List<CommandDescription> branchCommands = exec.previousCommands().stream().skip(1).toList();
            forkCmd.append(branchCommands.stream().map(CommandDescription::commandString).collect(Collectors.joining(" ")));
            if (i + 1 == branchToRetain) {
                keptBranchCommands = branchCommands;
            }

            forkCmd.append(")");
        }
        forkCmd.append(" | WHERE _fork == \"fork").append(branchToRetain).append("\" | DROP _fork");
        return new CommandDescription(FORK, this, forkCmd.toString(), Map.of(KEPT_BRANCH_COMMANDS, keptBranchCommands));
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
        return CommandGenerator.expectSameRowCount(previousCommands, previousOutput, output);
    }

    /**
     * Builds one FORK branch: replays the commands before FORK, then appends each generated command only if it runs and keeps the
     * input schema. Enforcing the same schema is stricter than FORK needs (it only needs types to match on columns that are present),
     * but since branches are generated independently, this produces more valid FORK queries.
     */
    static final class BranchExecutor implements EsqlQueryGenerator.Executor {
        private final QueryExecutor executor;
        private final List<Column> inputSchema;
        private final List<CommandDescription> previousCommands = new ArrayList<>();
        private boolean continueExecuting;
        private QueryExecuted previousResult;

        BranchExecutor(QueryExecutor executor, List<Column> inputSchema) {
            this.executor = executor;
            this.inputSchema = inputSchema;
        }

        @Override
        public void run(CommandGenerator generator, CommandDescription current) {
            final String command = current.commandString();
            final QueryExecuted result = previousResult == null
                ? executor.execute(command, 0)
                : executor.execute(previousResult.query() + command, previousResult.depth());
            previousResult = result;

            continueExecuting = result.exception() == null && sameSchema(result.outputSchema(), inputSchema);
            if (continueExecuting) {
                previousCommands.add(current);
            }
        }

        @Override
        public List<CommandDescription> previousCommands() {
            return previousCommands;
        }

        @Override
        public boolean continueExecuting() {
            return continueExecuting;
        }

        @Override
        public List<Column> currentSchema() {
            return inputSchema;
        }
    }

    /**
     * Compares names and types (including union types) but not {@link Column#indexMapped()}: the input schema carries flags
     * derived by the test, while a freshly executed schema has them all {@code true}, so comparing them would reject every branch
     * whose input has a derived column.
     */
    private static boolean sameSchema(List<Column> executed, List<Column> expected) {
        return withoutIndexMapped(executed).equals(withoutIndexMapped(expected));
    }

    private static List<Column> withoutIndexMapped(List<Column> columns) {
        return columns.stream().map(c -> new Column(c.name(), c.type(), c.originalTypes())).toList();
    }
}
