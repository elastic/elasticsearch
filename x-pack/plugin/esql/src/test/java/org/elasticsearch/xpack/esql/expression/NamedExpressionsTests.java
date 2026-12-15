/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;

import static org.elasticsearch.xpack.esql.expression.NamedExpressions.appendUnshadowedExpressions;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;

public class NamedExpressionsTests extends ESTestCase {

    public void testAppendUnshadowedKeepsFieldsFirstAndInOrder() {
        Attribute b = attribute("b");
        Attribute a = attribute("a");
        Attribute c = attribute("c");
        assertThat(appendUnshadowedExpressions(List.of(b, a), List.of(c)), contains(b, a, c));
    }

    public void testAppendUnshadowedSkipsAdditionsWhoseNameIsTaken() {
        Attribute x = attribute("x");
        Attribute shadowedX = attribute("x");
        Attribute y = attribute("y");
        assertThat(appendUnshadowedExpressions(List.of(x), List.of(shadowedX, y)), contains(x, y));
    }

    public void testAppendUnshadowedWithNothingToAdd() {
        Attribute x = attribute("x");
        assertThat(appendUnshadowedExpressions(List.of(x), List.of()), contains(x));
        assertThat(appendUnshadowedExpressions(List.of(), List.of()), empty());
    }

    private static Attribute attribute(String name) {
        return new ReferenceAttribute(Source.EMPTY, name, DataType.INTEGER);
    }
}
