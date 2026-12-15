/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ElementRead;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.UnaryOperator;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * {@link ExternalSourceExec#elementReads()} is local planning state that a later rule must not lose: a scan that drops it
 * reads the column as nulls, which a {@code NESTED_EXPAND} takes for rows without elements.
 */
public class ExternalSourceExecElementReadsTests extends ESTestCase {
    private static final Attribute ID = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
    private static final Attribute ITEMS = new ReferenceAttribute(Source.EMPTY, "items", DataType.UNSUPPORTED);
    private static final List<ElementRead> READS = List.of(
        new ElementRead("items", List.of(DatasetField.value("sku", DataType.KEYWORD, true)))
    );

    /** Every method that returns a copy of the scan, with an argument that changes something else. */
    private static Map<String, UnaryOperator<ExternalSourceExec>> copies() {
        Map<String, UnaryOperator<ExternalSourceExec>> copies = new LinkedHashMap<>();
        copies.put("withMatchInitialPage", e -> e.withMatchInitialPage(null));
        copies.put("withSplits", e -> e.withSplits(List.of()));
        copies.put("withFileList", e -> e.withFileList(null));
        copies.put("withSchemaMap", e -> e.withSchemaMap(Map.of()));
        copies.put("withPagedListing", e -> e.withPagedListing(true));
        copies.put("withListingContinuation", e -> e.withListingContinuation(null));
        copies.put("withPushedFilter", e -> e.withPushedFilter("filter"));
        copies.put("withPushedFilterAndExpressions", e -> e.withPushedFilterAndExpressions("filter", List.of()));
        copies.put("withPushedLimit", e -> e.withPushedLimit(5));
        copies.put("withAttributes", e -> e.withAttributes(List.of(ITEMS)));
        copies.put("withPushedTopN", e -> e.withPushedTopN(null));
        copies.put("withUnifiedSchema", e -> e.withUnifiedSchema(null));
        copies.put("withDeferredExtraction", ExternalSourceExec::withDeferredExtraction);
        copies.put("withDatasetName", e -> e.withDatasetName("ds"));
        copies.put("withDeclaredReadSpec", e -> e.withDeclaredReadSpec(DeclaredReadSpec.of(Map.of("a", "b"))));
        copies.put("withEstimatedRowSize", e -> e.withEstimatedRowSize(99));
        copies.put("withPruningConditions", e -> e.withPruningConditions(List.of(Literal.TRUE)));
        copies.put("withElementReads", e -> e.withElementReads(e.elementReads()));
        return copies;
    }

    public void testEveryCopyKeepsTheElementReads() {
        ExternalSourceExec stamped = scan().withElementReads(READS);
        for (Map.Entry<String, UnaryOperator<ExternalSourceExec>> copy : copies().entrySet()) {
            assertEquals(copy.getKey(), READS, copy.getValue().apply(stamped).elementReads());
        }
    }

    /**
     * A new public copy method fails here until it is added to {@link #copies()}, and so checked above. Only public methods
     * are visible to the reflection the build allows, so the one protected copy, {@code withEstimatedRowSize}, is listed by hand.
     */
    public void testCopiesListsEveryCopyMethod() {
        Set<String> declared = new TreeSet<>(Set.of("withEstimatedRowSize"));
        for (Method method : ExternalSourceExec.class.getMethods()) {
            if (method.getDeclaringClass() == ExternalSourceExec.class
                && method.getReturnType() == ExternalSourceExec.class
                && Modifier.isStatic(method.getModifiers()) == false) {
                declared.add(method.getName());
            }
        }
        assertEquals(declared, new TreeSet<>(copies().keySet()));
    }

    /** Rules that rewrite a node through its info, and the row-size estimate, rebuild it without the with methods. */
    public void testRebuildsKeepTheElementReads() {
        ExternalSourceExec stamped = scan().withElementReads(READS);
        PhysicalPlan rebuilt = stamped.transformPropertiesOnly(Integer.class, size -> size == null ? null : size + 1);
        assertNotSame(stamped, rebuilt);
        assertEquals(READS, ((ExternalSourceExec) rebuilt).elementReads());
        PhysicalPlan estimated = stamped.estimateRowSize(new EstimatesRowSize.State());
        assertNotSame(stamped, estimated);
        assertEquals(READS, ((ExternalSourceExec) estimated).elementReads());
    }

    public void testElementReadsTakePartInEqualityAndTheNodeString() {
        ExternalSourceExec plain = scan();
        ExternalSourceExec stamped = plain.withElementReads(READS);
        assertNotEquals(plain, stamped);
        assertEquals(stamped, plain.withElementReads(READS));
        assertEquals(stamped.hashCode(), plain.withElementReads(READS).hashCode());
        assertThat(stamped.nodeString(), containsString("[elements=[items]]"));
        assertThat(plain.nodeString(), not(containsString("elements=")));
    }

    private static ExternalSourceExec scan() {
        return new ExternalSourceExec(Source.EMPTY, "s3://bucket/data.parquet", "parquet", List.of(ID, ITEMS), Map.of(), Map.of(), 10);
    }
}
