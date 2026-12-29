/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.generator.command.pipe;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.QueryExecutor;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator.CommandDescription;
import org.elasticsearch.xpack.esql.generator.command.source.FromGenerator;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;

public class SubqueryJoinGeneratorTests extends ESTestCase {

    /**
     * FORK is pruned down to the branch it keeps, so a JOIN in that branch is an earlier JOIN of every later one. Its right side
     * read {@code flattened_paths_mapped}, whose flattened {@code attributes} is gone from the columns after {@code KEEP id}.
     */
    public void testLeftFlattenedFieldsIncludeAJoinInTheKeptForkBranch() {
        QueryExecutor executor = (query, depth) -> new QueryExecuted(
            query,
            depth,
            List.of(new Column("id", "keyword", List.of())),
            List.of(),
            null
        );
        var from = new CommandDescription("from", FromGenerator.INSTANCE, "FROM left_idx", Map.of());
        var join = new CommandDescription(
            SubqueryJoinGenerator.SUBQUERY_JOIN,
            SubqueryJoinGenerator.INSTANCE,
            " | JOIN (FROM flattened_paths_mapped | KEEP id | LIMIT 100) ON id",
            Map.of(SubqueryJoinGenerator.FLATTENED_FIELDS, List.of("attributes"))
        );
        var fork = new CommandDescription(
            ForkGenerator.FORK,
            ForkGenerator.INSTANCE,
            " | FORK (where true | JOIN (FROM flattened_paths_mapped | KEEP id | LIMIT 100) ON id) (where true)"
                + " | WHERE _fork == \"fork1\" | DROP _fork",
            Map.of(ForkGenerator.KEPT_BRANCH_COMMANDS, List.of(join))
        );

        assertThat(SubqueryJoinGenerator.leftFlattenedFields(List.of(from, fork), executor), contains("attributes"));
    }
}
