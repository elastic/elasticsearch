/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.ExternalPlanningReservation;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;

public class SchemaInternerTests extends ESTestCase {

    public void testEqualColumnsShareOneFieldAndOneAttribute() {
        SchemaInterner interner = new SchemaInterner(null, 0);
        DatasetField first = field("id", DataType.LONG, Nullability.TRUE);
        DatasetField second = field("id", DataType.LONG, Nullability.TRUE);
        assertNotSame(first, second);

        SchemaInterner.Shape canonical = interner.canonicalize(List.of(first));
        assertSame(first, canonical.columns().get(0));
        assertEquals("id", canonical.attributes().get(0).name());
        assertEquals(DataType.LONG, canonical.attributes().get(0).dataType());
        assertEquals(Nullability.TRUE, canonical.attributes().get(0).nullable());

        SchemaInterner.Shape again = interner.canonicalize(List.of(second));
        assertSame(first, again.columns().get(0));
        assertSame(canonical.attributes().get(0), again.attributes().get(0));
    }

    public void testDifferentTypeNullabilityOrChildrenIsADifferentColumn() {
        SchemaInterner interner = new SchemaInterner(null, 0);
        DatasetField amountLong = field("amount", DataType.LONG, Nullability.FALSE);
        DatasetField amountDouble = field("amount", DataType.DOUBLE, Nullability.FALSE);
        DatasetField nullable = field("amount", DataType.LONG, Nullability.TRUE);
        DatasetField withChild = new DatasetField(
            "amount",
            DataType.LONG,
            Nullability.FALSE,
            true,
            Map.of("x", field("x", DataType.KEYWORD, Nullability.TRUE)),
            null
        );

        Attribute base = interner.canonicalize(List.of(amountLong)).attributes().get(0);
        assertNotSame(base, interner.canonicalize(List.of(amountDouble)).attributes().get(0));
        assertNotSame(base, interner.canonicalize(List.of(nullable)).attributes().get(0));
        assertNotSame(base, interner.canonicalize(List.of(withChild)).attributes().get(0));
    }

    public void testSameSequenceReusesTheShapeAndALongerSequenceSharesPrefixColumns() {
        SchemaInterner interner = new SchemaInterner(null, 0);
        SchemaInterner.Shape first = interner.canonicalize(
            List.of(field("id", DataType.LONG, Nullability.FALSE), field("name", DataType.KEYWORD, Nullability.FALSE))
        );
        SchemaInterner.Shape second = interner.canonicalize(
            List.of(field("id", DataType.LONG, Nullability.FALSE), field("name", DataType.KEYWORD, Nullability.FALSE))
        );
        assertSame(first, second);

        SchemaInterner.Shape longer = interner.canonicalize(
            List.of(
                field("id", DataType.LONG, Nullability.FALSE),
                field("name", DataType.KEYWORD, Nullability.FALSE),
                field("extra", DataType.INTEGER, Nullability.FALSE)
            )
        );
        assertNotSame(first, longer);
        assertSame(first.attributes().get(0), longer.attributes().get(0));
        assertSame(first.attributes().get(1), longer.attributes().get(1));
        assertSame(first.columns().get(0), longer.columns().get(0));
    }

    /** Two shapes that share a column produce file schemas that share that column's attribute. */
    public void testInternedSchemasShareTheAttributesOfACommonColumn() {
        SchemaInterner interner = new SchemaInterner(null, 0);
        ExternalSchema a = interner.intern(
            interner.canonicalize(List.of(field("id", DataType.LONG, Nullability.FALSE), field("a", DataType.KEYWORD, Nullability.TRUE)))
        );
        ExternalSchema b = interner.intern(
            interner.canonicalize(List.of(field("id", DataType.LONG, Nullability.FALSE), field("b", DataType.DOUBLE, Nullability.TRUE)))
        );
        assertNotSame(a, b);
        assertSame(a.attributes().get(0), b.attributes().get(0));
    }

    public void testOverflowChargesOnlyTheExcessOverTheAllowance() {
        CircuitBreaker breaker = requestBreaker("1mb");
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        // A one-character-named column is columnBytes(1) and its one-column shape is 40. The allowance covers the
        // first of each and only part of the next.
        long column = HeapEstimates.columnBytes(1);
        long allowance = column + 40L + 40L;
        SchemaInterner interner = new SchemaInterner(reservation, allowance);
        interner.canonicalize(List.of(field("a", DataType.KEYWORD, Nullability.FALSE)));
        assertThat(reservation.queryHeld(), equalTo(0L));

        interner.canonicalize(List.of(field("b", DataType.LONG, Nullability.FALSE)));
        // retained after both shapes: 2 * (column + 40). Overflow above the allowance is less than the second
        // canonicalize's full cost (column + 40) and is not another 760 credit.
        long overflow = 2 * (column + 40L) - allowance;
        assertThat(reservation.queryHeld(), equalTo(overflow));
        assertThat(reservation.queryHeld(), lessThan(column + 40L));
        assertThat(reservation.queryHeld(), lessThan(760L));
    }

    public void testBreakerRejectsTheNextColumnWithoutPublishingIt() {
        CircuitBreaker breaker = requestBreaker("40b");
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        // Covers the first column and its shape with room to spare, so only the next column's charge can trip.
        SchemaInterner interner = new SchemaInterner(reservation, HeapEstimates.columnBytes(1) + 40L + 40L);
        SchemaInterner.Shape kept = interner.canonicalize(List.of(field("a", DataType.KEYWORD, Nullability.FALSE)));
        assertThat(reservation.queryHeld(), equalTo(0L));

        DatasetField rejected = field("b", DataType.LONG, Nullability.FALSE);
        expectThrows(CircuitBreakingException.class, () -> interner.canonicalize(List.of(rejected)));
        assertThat(reservation.queryHeld(), equalTo(0L));

        // A published "b" would make this a shape-only charge, which the 40-byte limit admits. The throw means the
        // rejected instance was not put.
        expectThrows(CircuitBreakingException.class, () -> interner.canonicalize(List.of(field("b", DataType.LONG, Nullability.FALSE))));
        assertThat(reservation.queryHeld(), equalTo(0L));

        SchemaInterner.Shape followUp = interner.canonicalize(List.of(field("a", DataType.KEYWORD, Nullability.FALSE)));
        assertSame(kept, followUp);
    }

    /**
     * A flattened nested field is named by its whole dotted path, so a column's cost is its name.
     * Two schemas of equal column count must not cost the same, and the new name charge alone is what refuses the long one.
     */
    public void testColumnNameLengthIsCharged() {
        String longName = "a.".repeat(1_000);
        List<Attribute> shortNamed = List.of(attribute("a", DataType.KEYWORD, Nullability.FALSE, false));
        List<Attribute> longNamed = List.of(attribute(longName, DataType.KEYWORD, Nullability.FALSE, false));
        assertThat(
            SchemaInterner.privateListBytes(longNamed) - SchemaInterner.privateListBytes(shortNamed),
            equalTo(2L * (longName.length() - 1))
        );

        CircuitBreaker breaker = requestBreaker("1kb");
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        // No allowance, so everything retained is charged.
        new SchemaInterner(reservation, 0L).canonicalize(DatasetField.valuesOf(shortNamed));
        long baseline = reservation.queryHeld();

        expectThrows(
            CircuitBreakingException.class,
            () -> new SchemaInterner(reservation, 0L).canonicalize(DatasetField.valuesOf(longNamed))
        );
        assertThat(reservation.queryHeld(), equalTo(baseline));
    }

    /**
     * CI csv/tsv spec leftover {@code 64} is this interned schema-object shell once column/shape
     * costs filled the listing credit. {@code PlanExecutor.bindPlanningReservation} wraps the session
     * listener with {@link ActionListener#releaseBefore}; this test uses that wrap so a missing close
     * leaks the 64 bytes. HeaderBudget {@code SET_ENTRY_BYTES} is also 64 but rides a larger per-column
     * formula, so it cannot be the always-exactly-64 leftover.
     */
    public void testInternedSchemaShellIsSixtyFourPlanningBytesAndCloseRefundsThem() {
        CircuitBreaker breaker = requestBreaker("1mb");
        long baseline = breaker.getUsed();
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        long column = HeapEstimates.columnBytes(1);
        long oneColumnShape = 40L;
        SchemaInterner interner = new SchemaInterner(reservation, column + oneColumnShape);
        SchemaInterner.Shape canonical = interner.canonicalize(List.of(field("a", DataType.KEYWORD, Nullability.FALSE)));
        assertThat(reservation.queryHeld(), equalTo(0L));

        PlainActionFuture<Void> done = new PlainActionFuture<>();
        ActionListener<Void> session = ActionListener.releaseBefore(reservation, done);
        interner.intern(canonical);
        assertThat(reservation.queryHeld(), equalTo(64L));
        assertThat(breaker.getUsed(), equalTo(baseline + 64L));

        session.onResponse(null);
        done.actionGet();
        assertThat(reservation.queryHeld(), equalTo(0L));
        assertThat(breaker.getUsed(), equalTo(baseline));
    }

    public void testMaxAllowanceChargesNothing() {
        CircuitBreaker breaker = requestBreaker("1mb");
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        SchemaInterner interner = new SchemaInterner(reservation, 0);
        interner.ensureAllowance(Long.MAX_VALUE);
        List<DatasetField> wide = List.of(
            field("c0", DataType.INTEGER, Nullability.FALSE),
            field("c1", DataType.INTEGER, Nullability.FALSE),
            field("c2", DataType.INTEGER, Nullability.FALSE),
            field("c3", DataType.INTEGER, Nullability.FALSE),
            field("c4", DataType.INTEGER, Nullability.FALSE),
            field("c5", DataType.INTEGER, Nullability.FALSE)
        );
        interner.canonicalize(wide);
        interner.intern(new ColumnMapping(new int[] { 0, 1, 2, 3, 4, 5 }, null));
        interner.intern(interner.canonicalize(wide));
        assertThat(reservation.queryHeld(), equalTo(0L));
    }

    private static DatasetField field(String name, DataType type, Nullability nullability) {
        return DatasetField.value(name, type, nullability);
    }

    private static Attribute attribute(String name, DataType type, Nullability nullability, boolean synthetic) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, nullability, new NameId(), synthetic);
    }

    private static CircuitBreaker requestBreaker(String limit) {
        Settings settings = Settings.builder()
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), limit)
            .put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false)
            .build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        return new HierarchyCircuitBreakerService(CircuitBreakerMetrics.NOOP, settings, List.of(), clusterSettings).getBreaker(
            CircuitBreaker.REQUEST
        );
    }
}
