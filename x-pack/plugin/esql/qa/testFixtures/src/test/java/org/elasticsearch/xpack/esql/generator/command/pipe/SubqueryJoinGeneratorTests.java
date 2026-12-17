/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.generator.command.pipe;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.GenerationContext;
import org.elasticsearch.xpack.esql.generator.GenerativeFeature;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.QueryExecutor;
import org.elasticsearch.xpack.esql.generator.SubqueryGenerator;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator.QuerySchema;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.generator.command.CommandGenerator.EMPTY_DESCRIPTION;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.startsWith;

public class SubqueryJoinGeneratorTests extends ESTestCase {

    private final SubqueryJoinGenerator generator = new SubqueryJoinGenerator();

    public void testNoUsableKey() {
        var left = List.of(column("name", "integer"), column("id", "unsigned_long"), column("point", "geo_point"));
        var right = List.of(column("name", "keyword"), column("id", "unsigned_long"), column("point", "geo_point"));
        assertSame(EMPTY_DESCRIPTION, generator.join(left, "other", right));
    }

    public void testSubqueryDroppingAllColumnsCannotSupplyAJoinKey() {
        var context = GenerationContext.root(Set.of(GenerativeFeature.SUBQUERY_JOIN));
        var schema = new QuerySchema(List.of("logs"), List.of(), List.of(), Set.of());
        var source = List.of(column("id", "integer"));
        // Model a successful DROP of the last field without depending on which pipe the random generator picks.
        QueryExecutor executor = (query, depth) -> new QueryExecuted(
            query,
            depth,
            query.contains("|") ? List.of() : source,
            List.of(),
            null
        );
        SubqueryGenerator.SubqueryResult result = randomValueOtherThanMany(
            subquery -> subquery.queryText().contains("|") == false,
            () -> SubqueryGenerator.build(context, schema, executor)
        );
        assertSame(EMPTY_DESCRIPTION, generator.joinSubquery(source, result.queryText(), result.outputSchema()));
    }

    public void testQuotedAliasAndShadowedColumn() {
        var left = List.of(column("old`id", "integer"), column("name", "keyword"), column("flag", "boolean"));
        var right = List.of(column("new-id", "long"), column("window", "date_range"), column("name", "ip"));
        var command = generator.joinSubquery(left, "FROM other", right);
        assertThat(command.commandString(), startsWith(" | EVAL `new-id` = `old``id` | "));
        assertThat(command.commandString(), containsString("JOIN (FROM other | KEEP `new-id`, `name` | LIMIT 100) ON `new-id`"));
        assertEquals(List.of("name"), command.context().get(SubqueryJoinGenerator.RIGHT_COLUMNS));
        var expected = List.of(left.getFirst(), left.getLast(), column("new-id", "integer"), right.getLast());
        assertTrue(generator.validateOutput(List.of(), command, left, List.of(), expected, List.of()).success());
        assertFalse(generator.validateOutput(List.of(), command, left, List.of(), left, List.of()).success());
    }

    public void testFieldListsAndNullKeyValidation() {
        assumeTrue("requires subquery JOINs", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY_SHORT_FORMS.isEnabled());
        var left = List.of(column("id", "long"), column("user-name", "keyword"));
        var right = List.of(column("id", "integer"), column("user-name", "text"));
        Set<String> keywords = new HashSet<>();
        Set<Integer> keyCounts = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            var command = generator.join(left, "other", right);
            String text = command.commandString();
            var join = as(TEST_PARSER.parseQuery("FROM logs" + text), SubqueryJoin.class);
            keywords.add(text.substring(3, text.indexOf(" other ON")));
            List<String> keys = join.config().leftFields().stream().map(Attribute::name).toList();
            assertEquals(keys, join.config().rightFields().stream().map(Attribute::name).toList());
            assertEquals(keys.size(), Set.copyOf(keys).size());
            keyCounts.add(keys.size());
            List<Column> columns = keys.equals(List.of("user-name")) ? List.of(left.getLast(), right.getFirst()) : left;
            var result = generator.validateOutput(List.of(), command, left, List.of(), columns, List.of(Arrays.asList(null, null)));
            assertEquals(text, join.config().type() == JoinTypes.LEFT, result.success());
        }
        assertThat(keywords, containsInAnyOrder("JOIN", "INNER JOIN", "LEFT JOIN", "LEFT OUTER JOIN"));
        assertThat(keyCounts, containsInAnyOrder(1, 2));
    }

    private static Column column(String name, String type) {
        return new Column(name, type, List.of());
    }
}
