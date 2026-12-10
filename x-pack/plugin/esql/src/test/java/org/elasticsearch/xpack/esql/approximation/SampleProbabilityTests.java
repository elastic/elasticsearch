/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.approximation;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;

import static org.hamcrest.Matchers.equalTo;

public class SampleProbabilityTests extends ESTestCase {

    /**
     * The placeholder will always be substituted with a concrete non-null double before execution.
     * It must not be treated as nullable by optimizer rules (e.g. FoldNull, PropagateNullable).
     */
    public void testPlaceHolderIsNotNullable() {
        var placeholder = new SampleProbability.PlaceHolder(Source.EMPTY, randomInt());
        assertThat(placeholder.nullable(), equalTo(Nullability.FALSE));
    }
}
