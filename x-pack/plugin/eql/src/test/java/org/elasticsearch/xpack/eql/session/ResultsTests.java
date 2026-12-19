/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.session;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.eql.execution.payload.AbstractPayload;

import java.util.List;

import static org.hamcrest.Matchers.equalTo;

public class ResultsTests extends ESTestCase {

    public void testFromPayloadPreservesTimedOut() {
        for (Payload.Type type : Payload.Type.values()) {
            for (boolean timedOut : new boolean[] { true, false }) {
                Results results = Results.fromPayload(new TestPayload(type, timedOut));
                assertThat("type [" + type + "]", results.timedOut(), equalTo(timedOut));
            }
        }
    }

    private static class TestPayload extends AbstractPayload {
        private final Type type;

        TestPayload(Type type, boolean timedOut) {
            super(timedOut, TimeValue.timeValueMillis(1), List.of(), List.of());
            this.type = type;
        }

        @Override
        public Type resultType() {
            return type;
        }

        @Override
        public List<?> values() {
            return List.of();
        }
    }
}
