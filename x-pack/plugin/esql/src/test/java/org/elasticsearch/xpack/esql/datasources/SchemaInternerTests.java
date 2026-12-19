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
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.ListDatasetField;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThan;

public class SchemaInternerTests extends ESTestCase {

    public void testSameColumnKeyReusesTheFirstAttribute() {
        SchemaInterner interner = new SchemaInterner(null, 0);
        DatasetField first = attribute("id", DataType.LONG, true);
        DatasetField second = attribute("id", DataType.LONG, true);
        assertNotSame(first, second);

        List<DatasetField> canonical = interner.canonicalize(List.of(first));
        assertSame(first, canonical.get(0));
        assertSame(first, interner.canonicalize(List.of(second)).get(0));
    }

    public void testDifferentTypeOrNullabilityIsADifferentColumn() {
        SchemaInterner interner = new SchemaInterner(null, 0);
        DatasetField amountLong = attribute("amount", DataType.LONG, false);
        DatasetField amountDouble = attribute("amount", DataType.DOUBLE, false);
        DatasetField nullable = attribute("amount", DataType.LONG, true);

        assertNotSame(interner.canonicalize(List.of(amountLong)).get(0), interner.canonicalize(List.of(amountDouble)).get(0));
        assertNotSame(interner.canonicalize(List.of(amountLong)).get(0), interner.canonicalize(List.of(nullable)).get(0));
    }

    public void testSameSequenceReusesTheListAndALongerSequenceSharesPrefixFields() {
        SchemaInterner interner = new SchemaInterner(null, 0);
        DatasetField id = attribute("id", DataType.LONG, false);
        DatasetField name = attribute("name", DataType.KEYWORD, false);
        List<DatasetField> first = interner.canonicalize(List.of(id, name));
        List<DatasetField> second = interner.canonicalize(
            List.of(attribute("id", DataType.LONG, false), attribute("name", DataType.KEYWORD, false))
        );
        assertSame(first, second);

        List<DatasetField> longer = interner.canonicalize(
            List.of(
                attribute("id", DataType.LONG, false),
                attribute("name", DataType.KEYWORD, false),
                attribute("extra", DataType.INTEGER, false)
            )
        );
        assertNotSame(first, longer);
        assertSame(first.get(0), longer.get(0));
        assertSame(first.get(1), longer.get(1));
    }

    public void testOverflowChargesOnlyTheExcessOverTheAllowance() {
        CircuitBreaker breaker = requestBreaker("1mb");
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        // A one-character-named column is columnBytes(1) and its one-column shape is 40. The allowance covers the
        // first of each and only part of the next.
        long column = HeapEstimates.columnBytes(1);
        long allowance = column + 40L + 40L;
        SchemaInterner interner = new SchemaInterner(reservation, allowance);
        interner.canonicalize(List.of(attribute("a", DataType.KEYWORD, false)));
        assertThat(reservation.queryHeld(), equalTo(0L));

        interner.canonicalize(List.of(attribute("b", DataType.LONG, false)));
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
        List<DatasetField> kept = interner.canonicalize(List.of(attribute("a", DataType.KEYWORD, false)));
        assertThat(reservation.queryHeld(), equalTo(0L));

        DatasetField rejected = attribute("b", DataType.LONG, false);
        expectThrows(CircuitBreakingException.class, () -> interner.canonicalize(List.of(rejected)));
        assertThat(reservation.queryHeld(), equalTo(0L));

        // A published "b" would make this a shape-only charge, which the 40-byte limit admits. The throw means the
        // rejected instance was not put.
        expectThrows(CircuitBreakingException.class, () -> interner.canonicalize(List.of(attribute("b", DataType.LONG, false))));
        assertThat(reservation.queryHeld(), equalTo(0L));

        List<DatasetField> followUp = interner.canonicalize(List.of(attribute("a", DataType.KEYWORD, false)));
        assertSame(kept, followUp);
        assertNotSame(rejected, followUp.get(0));
    }

    /**
     * A flattened nested field is named by its whole dotted path, so a column's cost is its name.
     * Two schemas of equal column count must not cost the same, and the new name charge alone is what refuses the long one.
     */
    public void testColumnNameLengthIsCharged() {
        String longName = "a.".repeat(1_000);
        List<DatasetField> shortNamed = List.of(attribute("a", DataType.KEYWORD, false));
        List<DatasetField> longNamed = List.of(attribute(longName, DataType.KEYWORD, false));
        assertThat(
            SchemaInterner.privateListBytes(longNamed) - SchemaInterner.privateListBytes(shortNamed),
            equalTo(2L * (longName.length() - 1))
        );

        CircuitBreaker breaker = requestBreaker("1kb");
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        // No allowance, so everything retained is charged.
        new SchemaInterner(reservation, 0L).canonicalize(shortNamed);
        long baseline = reservation.queryHeld();

        expectThrows(CircuitBreakingException.class, () -> new SchemaInterner(reservation, 0L).canonicalize(longNamed));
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
        List<DatasetField> canonical = interner.canonicalize(List.of(attribute("a", DataType.KEYWORD, false)));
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
            attribute("c0", DataType.INTEGER, false),
            attribute("c1", DataType.INTEGER, false),
            attribute("c2", DataType.INTEGER, false),
            attribute("c3", DataType.INTEGER, false),
            attribute("c4", DataType.INTEGER, false),
            attribute("c5", DataType.INTEGER, false)
        );
        interner.canonicalize(wide);
        interner.intern(new ColumnMapping(new int[] { 0, 1, 2, 3, 4, 5 }, null));
        interner.intern(interner.canonicalize(wide));
        assertThat(reservation.queryHeld(), equalTo(0L));
    }

    public void testChildrenAreCharged() {
        DatasetField bare = attribute("items", DataType.UNSUPPORTED, true);
        DatasetField described = withChildren("items");
        long childBytes = 0;
        for (DatasetField child : described.children().values()) {
            childBytes += HeapEstimates.columnBytes(child);
        }
        assertThat(
            SchemaInterner.privateListBytes(List.of(described)) - SchemaInterner.privateListBytes(List.of(bare)),
            equalTo(childBytes)
        );

        ExternalPlanningReservation bareReservation = new ExternalPlanningReservation(requestBreaker("1mb"));
        new SchemaInterner(bareReservation, 0L).canonicalize(List.of(bare));
        ExternalPlanningReservation describedReservation = new ExternalPlanningReservation(requestBreaker("1mb"));
        new SchemaInterner(describedReservation, 0L).canonicalize(List.of(described));
        assertThat(describedReservation.queryHeld() - bareReservation.queryHeld(), equalTo(childBytes));
    }

    private static ListDatasetField withChildren(String name) {
        return DatasetField.list(
            name,
            true,
            DatasetField.struct(
                "element",
                true,
                Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, true), "qty", DatasetField.value("qty", DataType.LONG, true))
            )
        );
    }

    private static DatasetField attribute(String name, DataType type, boolean nullable) {
        return datasetColumn(name, type, nullable);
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
