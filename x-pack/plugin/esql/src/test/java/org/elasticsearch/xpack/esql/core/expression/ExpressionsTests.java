/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;

import java.util.List;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.sameInstance;

public class ExpressionsTests extends ESTestCase {

    public void testCompareStableOrdersNullsFirst() {
        assertEquals(0, Expressions.compareStable(null, null));
        assertThat(Expressions.compareStable(null, Literal.TRUE), lessThan(0));
        assertThat(Expressions.compareStable(Literal.TRUE, null), greaterThan(0));
    }

    public void testKeepExistingUnsupportedAttributesKeepsAlwaysNullWhenStillAlwaysNull() {
        UnsupportedAttribute existing = unsupported(true);
        List<Attribute> kept = Expressions.keepExistingUnsupportedAttributes(List.of(unsupported(true)), List.of(existing));
        assertThat(kept.getFirst(), sameInstance(existing));
    }

    public void testKeepExistingUnsupportedAttributesClearsAlwaysNullWhenUnsupportedColumnMayHoldValues() {
        UnsupportedAttribute existing = unsupported(true);
        List<Attribute> kept = Expressions.keepExistingUnsupportedAttributes(List.of(unsupported(false)), List.of(existing));
        assertKeptWithAlwaysNull(kept.getFirst(), existing, false);
    }

    public void testKeepExistingUnsupportedAttributesClearsAlwaysNullWhenColumnIsSupported() {
        UnsupportedAttribute existing = unsupported(true);
        Attribute supported = new ReferenceAttribute(Source.EMPTY, "x", DataType.KEYWORD);
        List<Attribute> kept = Expressions.keepExistingUnsupportedAttributes(List.of(supported), List.of(existing));
        assertKeptWithAlwaysNull(kept.getFirst(), existing, false);
    }

    public void testKeepExistingUnsupportedAttributesNeverSetsAlwaysNull() {
        UnsupportedAttribute existing = unsupported(false);
        List<Attribute> kept = Expressions.keepExistingUnsupportedAttributes(List.of(unsupported(true)), List.of(existing));
        assertThat(kept.getFirst(), sameInstance(existing));
    }

    private static UnsupportedAttribute unsupported(boolean alwaysNull) {
        return new UnsupportedAttribute(Source.EMPTY, null, "x", new UnsupportedEsField("x", List.of("ip_range")), null, null, alwaysNull);
    }

    private static void assertKeptWithAlwaysNull(Attribute kept, UnsupportedAttribute existing, boolean alwaysNull) {
        assertThat(kept, instanceOf(UnsupportedAttribute.class));
        assertThat(kept.id(), is(existing.id()));
        assertThat(((UnsupportedAttribute) kept).originalTypes(), is(existing.originalTypes()));
        assertThat(((UnsupportedAttribute) kept).isAlwaysNull(), is(alwaysNull));
    }
}
