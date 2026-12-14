/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedField;
import org.elasticsearch.xpack.esql.datasources.DatasetNestedField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class NestedScopeAttributeTests extends ESTestCase {
    private static final DatasetNestedField ITEMS = new DatasetNestedField(NestedField.Kind.VALUE, "items", null, null);
    private static final DatasetNestedField EVENTS = new DatasetNestedField(NestedField.Kind.VALUE, "events", null, null);

    public void testCarriesItsNestedField() {
        NestedScopeAttribute attribute = attribute(ITEMS, new NameId());
        assertThat(NestedField.of(attribute), sameInstance(ITEMS));
        assertThat(NestedField.of(attribute.withName("$$nested_scope.items.other")), sameInstance(ITEMS));
    }

    public void testEqualityIncludesTheNestedField() {
        NameId id = new NameId();
        assertEquals(attribute(ITEMS, id), attribute(ITEMS, id));
        assertNotEquals(attribute(ITEMS, id), attribute(EVENTS, id));
    }

    public void testIsNeverSerialized() throws Exception {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            PlanStreamOutput planOut = new PlanStreamOutput(out, TEST_CFG);
            Exception e = expectThrows(UnsupportedOperationException.class, () -> planOut.writeNamedWriteable(attribute(ITEMS, null)));
            assertThat(e.getMessage(), equalTo("nested scope fields must be lowered before plan serialization"));
        }
    }

    private static NestedScopeAttribute attribute(NestedField field, NameId id) {
        return new NestedScopeAttribute(Source.EMPTY, "$$nested_scope.items.sku", DataType.KEYWORD, Nullability.TRUE, id, true, field);
    }
}
