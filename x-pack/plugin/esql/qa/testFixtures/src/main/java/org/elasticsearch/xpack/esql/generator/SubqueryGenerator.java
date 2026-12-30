/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.generator;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator;
import org.elasticsearch.xpack.esql.generator.command.source.FromGenerator;

import java.util.ArrayList;
import java.util.List;

/**
 * Builds a pipeline suitable for embedding in another query.
 * Each command is run incrementally against the cluster; the pipeline stops appending once a result has an empty schema,
 * but the empty-schema subquery is still returned. Inner exceptions propagate unless the executor considers them allowed.
 */
public final class SubqueryGenerator {

    private static final Logger logger = LogManager.getLogger(SubqueryGenerator.class);

    private static final int INNER_PIPE_DEPTH = 5;

    private SubqueryGenerator() {}

    /**
     * @param sourceSchema the output of the subquery's FROM, before its other commands drop or rename any column
     * @param commands the commands of the subquery, for the outer query to check what it may generate after them
     */
    public record SubqueryResult(
        String queryText,
        List<Column> outputSchema,
        List<Column> sourceSchema,
        List<CommandGenerator.CommandDescription> commands
    ) {}

    /**
     * Returns the subquery body and its output schema so the caller can append a projection before enclosing it in parentheses.
     * Throws {@link AllowedGeneratorFailureException} if the inner pipeline failed with an allowed/known error
     * (as judged by {@link QueryExecutor#isAllowedFailure}), so callers can detect and propagate the
     * allowed-failure signal rather than silently swallowing it.
     * Unexpected inner exceptions are rethrown as-is.
     */
    public static SubqueryResult build(GenerationContext outerContext, CommandGenerator.QuerySchema schema, QueryExecutor queryExecutor) {
        GenerationContext innerContext = outerContext.withSubqueryDepth(outerContext.subqueryDepth() + 1);
        InnerExecutor inner = new InnerExecutor(queryExecutor);

        EsqlQueryGenerator.generatePipeline(INNER_PIPE_DEPTH, FromGenerator.INSTANCE, schema, inner, false, queryExecutor, innerContext);

        QueryExecuted last = inner.lastResult;
        if (last.exception() != null) {
            if (queryExecutor.isAllowedFailure(last, inner.previousCommands(), inner.currentSchema())) {
                throw new AllowedGeneratorFailureException(last.query(), last.exception());
            }
            logger.warn(() -> "Subquery generation failed for inner query [" + last.query() + "]", last.exception());
            throw ExceptionsHelper.convertToRuntime(last.exception());
        }
        return new SubqueryResult(last.query(), inner.currentSchema(), inner.sourceSchema, List.copyOf(inner.previousCommands()));
    }

    /**
     * Inner Executor that runs each generated command incrementally and aborts on the first failure,
     * mirroring the discipline used by {@code ForkGenerator} for branch validation.
     */
    private static final class InnerExecutor implements EsqlQueryGenerator.Executor {

        private final QueryExecutor queryExecutor;
        private final List<CommandGenerator.CommandDescription> previousCommands = new ArrayList<>();
        private List<Column> currentSchema = List.of();
        private List<Column> sourceSchema = List.of();
        private QueryExecuted lastResult;
        private boolean continueExecuting = true;

        InnerExecutor(QueryExecutor queryExecutor) {
            this.queryExecutor = queryExecutor;
        }

        @Override
        public void run(CommandGenerator generator, CommandGenerator.CommandDescription current) {
            String fullQuery = lastResult == null ? current.commandString() : lastResult.query() + current.commandString();
            int depth = lastResult == null ? 0 : lastResult.depth();
            QueryExecuted result = queryExecutor.execute(fullQuery, depth);
            lastResult = result;
            if (result.exception() != null) {
                // Stop appending, but keep the last good schema (the columns the failing command operated on) so the
                // allowed-failure check can resolve non-index-mapped fields, instead of being handed an empty schema.
                continueExecuting = false;
                return;
            }
            if (result.outputSchema() == null || result.outputSchema().isEmpty()) {
                currentSchema = List.of();
                continueExecuting = false;
                return;
            }
            if (previousCommands.isEmpty()) {
                sourceSchema = result.outputSchema();
            }
            previousCommands.add(current);
            // Track indexMapped flags like the top-level generation loop, so full-text functions inside the subquery
            // are only generated against index-mapped fields (and residual failures can be recognized as known bugs).
            currentSchema = queryExecutor.updateIndexMapped(result.outputSchema(), currentSchema, current);
        }

        @Override
        public List<CommandGenerator.CommandDescription> previousCommands() {
            return previousCommands;
        }

        @Override
        public boolean continueExecuting() {
            return continueExecuting;
        }

        @Override
        public List<Column> currentSchema() {
            return currentSchema;
        }
    }
}
