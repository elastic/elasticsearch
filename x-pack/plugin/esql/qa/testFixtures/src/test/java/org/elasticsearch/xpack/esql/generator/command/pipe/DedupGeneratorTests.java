/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.generator.command.pipe;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.GenerationContext;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator.CommandDescription;

import java.util.List;
import java.util.Set;

import static org.elasticsearch.xpack.esql.generator.command.CommandGenerator.EMPTY_DESCRIPTION;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

public class DedupGeneratorTests extends ESTestCase {

    public void testSkipsColumnOfUnsupportedType() {
        assertSkipped(new Column("client_cidr", "unsupported", List.of("ip_range")));
    }

    public void testSkipsUnionTypeColumn() {
        assertSkipped(new Column("emp_no", "unsupported", List.of("integer", "long")));
    }

    public void testSkipsUnsupportedColumnWithoutOriginalTypes() {
        assertSkipped(new Column("x", "unsupported", List.of()));
    }

    public void testSkipsColumnOfNonGroupableType() {
        assertSkipped(new Column("network.eth0.tx", "aggregate_metric_double", List.of()));
    }

    public void testGeneratesOverGroupableColumns() {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        CommandDescription description = generate(List.of(column("env", "keyword"), column("emp_no", "integer")));
        assertThat(description.commandString(), is(" | DEDUP "));
    }

    private static void assertSkipped(Column column) {
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assertThat(generate(List.of(column("env", "keyword"), column)), is(sameInstance(EMPTY_DESCRIPTION)));
    }

    private static Column column(String name, String type) {
        return new Column(name, type, List.of());
    }

    private static CommandDescription generate(List<Column> previousOutput) {
        return DedupGenerator.INSTANCE.generate(
            List.of(),
            previousOutput,
            null,
            null,
            GenerationContext.root(Set.of(), capability -> true)
        );
    }
}
