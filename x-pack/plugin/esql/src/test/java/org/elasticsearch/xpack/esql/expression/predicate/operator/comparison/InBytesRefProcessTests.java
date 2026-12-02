/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.predicate.operator.comparison;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

import java.nio.charset.StandardCharsets;
import java.util.BitSet;

/**
 * Direct tests of the {@code BytesRef} overload of {@link In}'s evaluator kernel, which backs keyword, text, IP,
 * version and spatial {@code IN}.
 */
public class InBytesRefProcessTests extends ESTestCase {

    public void testMatchAndMiss() {
        BytesRef[] rhs = { new BytesRef("a"), new BytesRef("b") };
        assertTrue(In.process(null, null, new BytesRef("b"), rhs));
        assertFalse(In.process(null, null, new BytesRef("c"), rhs));
        assertFalse(In.process(null, null, new BytesRef("ab"), rhs));
        assertFalse(In.process(null, null, new BytesRef(""), rhs));
        assertTrue(In.process(null, null, new BytesRef(""), new BytesRef[] { new BytesRef("") }));
    }

    public void testEqualityIsBytewiseNotOffsetSensitive() {
        BytesRef lhs = new BytesRef("xxabcxx".getBytes(StandardCharsets.UTF_8), 2, 3);
        assertTrue(In.process(null, null, lhs, new BytesRef[] { new BytesRef("abc") }));
        // non-ASCII / high bytes
        BytesRef bin = new BytesRef(new byte[] { (byte) 0xFF, 0x00, (byte) 0x80 });
        assertTrue(In.process(null, null, bin, new BytesRef[] { new BytesRef(new byte[] { (byte) 0xFF, 0x00, (byte) 0x80 }) }));
        assertFalse(In.process(null, null, bin, new BytesRef[] { new BytesRef(new byte[] { (byte) 0xFF, 0x00 }) }));
    }

    public void testNullAndMultiValuedRhsSlotsAreSkipped() {
        BytesRef[] rhs = { null, new BytesRef("a"), new BytesRef("b") };
        BitSet nulls = new BitSet();
        nulls.set(0);
        BitSet mvs = new BitSet();
        mvs.set(1);
        assertFalse(In.process(nulls, mvs, new BytesRef("a"), rhs));
        assertTrue(In.process(nulls, mvs, new BytesRef("b"), rhs));
    }
}
