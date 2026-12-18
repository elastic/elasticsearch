/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedMetadataAttributeExpression;
import org.elasticsearch.xpack.esql.plan.IndexPattern;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.EqualsHashCodeTestUtils.checkEqualsAndHashCode;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * Unit tests for the parser-produced {@link UnresolvedEqlRelation} leaf: it reports itself unresolved (so the analyzer's
 * {@code ResolveEqlRelation} must replace it), exposes an empty output until then, labels itself {@code EQL} for
 * telemetry, and — being coordinator-local like its resolved counterpart — throws on serialization.
 */
public class UnresolvedEqlRelationTests extends ESTestCase {

    private static final IndexPattern PATTERN = new IndexPattern(EMPTY, "logs-*");
    private static final String QUERY = "process where true | head 5";
    private static final Map<String, Object> OPTIONS = Map.of("size", 10);
    private static final List<NamedExpression> METADATA = List.of(new UnresolvedMetadataAttributeExpression(EMPTY, "_id"));

    private static UnresolvedEqlRelation relation() {
        return new UnresolvedEqlRelation(EMPTY, PATTERN, QUERY, OPTIONS, EqlRelation.Mode.EVENT, true, METADATA);
    }

    public void testUnresolvedContract() {
        UnresolvedEqlRelation relation = relation();
        assertFalse("the parser node is unresolved by construction", relation.resolved());
        assertFalse(relation.expressionsResolved());
        assertThat("no schema until the analyzer resolves it", relation.output(), empty());
        assertThat(relation.unresolvedMessage(), containsString("Unresolved EQL query"));
    }

    public void testAccessors() {
        UnresolvedEqlRelation relation = relation();
        assertThat(relation.indexPattern(), equalTo(PATTERN));
        assertThat(relation.query(), equalTo(QUERY));
        assertThat(relation.mode(), equalTo(EqlRelation.Mode.EVENT));
        assertTrue(relation.hasExplicitLimit());
        assertThat(relation.options(), equalTo(OPTIONS));
        assertThat(relation.metadataFields().stream().map(MetadataAttribute::metadataName).toList(), contains("_id"));
    }

    public void testTelemetryLabelIsEql() {
        // Telemetry walks the pre-analysis plan, so this node — not EqlRelation — carries the command's label.
        assertThat(relation().telemetryLabel(), equalTo("EQL"));
    }

    public void testNodePropertiesExposeQuery() {
        assertThat(relation().nodeProperties(), contains(QUERY));
    }

    public void testToStringHasUnresolvedPrefix() {
        assertThat(relation().toString(), equalTo("?EQL[" + QUERY + "]"));
    }

    public void testCustomUnresolvedMessageIsCarried() {
        UnresolvedEqlRelation relation = new UnresolvedEqlRelation(
            EMPTY,
            PATTERN,
            QUERY,
            OPTIONS,
            EqlRelation.Mode.EVENT,
            true,
            METADATA,
            "Unknown index [logs-*]"
        );
        assertThat(relation.unresolvedMessage(), equalTo("Unknown index [logs-*]"));
    }

    public void testEqualsAndHashCode() {
        checkEqualsAndHashCode(
            relation(),
            r -> new UnresolvedEqlRelation(r.source(), PATTERN, r.query(), OPTIONS, r.mode(), r.hasExplicitLimit(), METADATA),
            UnresolvedEqlRelationTests::mutate
        );
    }

    private static UnresolvedEqlRelation mutate(UnresolvedEqlRelation r) {
        return switch (between(0, 2)) {
            case 0 -> new UnresolvedEqlRelation(
                r.source(),
                PATTERN,
                r.query() + " | head 1",
                OPTIONS,
                r.mode(),
                r.hasExplicitLimit(),
                METADATA
            );
            case 1 -> new UnresolvedEqlRelation(
                r.source(),
                PATTERN,
                r.query(),
                OPTIONS,
                EqlRelation.Mode.SAMPLE,
                r.hasExplicitLimit(),
                METADATA
            );
            case 2 -> new UnresolvedEqlRelation(r.source(), PATTERN, r.query(), OPTIONS, r.mode(), r.hasExplicitLimit() == false, METADATA);
            default -> throw new AssertionError();
        };
    }

    public void testWriteToThrowsCoordinatorLocal() {
        UnsupportedOperationException e = expectThrows(UnsupportedOperationException.class, () -> relation().writeTo(null));
        assertThat(e.getMessage(), containsString("not serialized"));
    }

    public void testGetWriteableNameThrowsCoordinatorLocal() {
        expectThrows(UnsupportedOperationException.class, () -> relation().getWriteableName());
    }
}
