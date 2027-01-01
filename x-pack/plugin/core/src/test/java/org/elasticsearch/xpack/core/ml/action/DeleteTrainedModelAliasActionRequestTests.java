/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.ml.action;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.xpack.core.ml.action.DeleteTrainedModelAliasAction.Request;

public class DeleteTrainedModelAliasActionRequestTests extends AbstractWireSerializingTestCase<Request> {

    @Override
    protected Request createTestInstance() {
        return new Request(randomAlphaOfLength(10), randomAlphaOfLength(10));
    }

    @Override
    protected Request mutateInstance(Request instance) {
        String modelAlias = instance.getModelAlias();
        String modelId = instance.getModelId();
        int value = randomInt(1);
        return switch (value) {
            case 0 -> new Request(randomValueOtherThan(modelAlias, () -> randomAlphaOfLength(10)), modelId);
            case 1 -> new Request(modelAlias, randomValueOtherThan(modelId, () -> randomAlphaOfLength(10)));
            default -> throw new IllegalStateException("Unexpected value " + value);
        };
    }

    @Override
    protected Writeable.Reader<Request> instanceReader() {
        return Request::new;
    }

    public void testCtor() {
        expectThrows(Exception.class, () -> new Request(null, randomAlphaOfLength(10)));
        expectThrows(Exception.class, () -> new Request(randomAlphaOfLength(10), null));
    }

}
