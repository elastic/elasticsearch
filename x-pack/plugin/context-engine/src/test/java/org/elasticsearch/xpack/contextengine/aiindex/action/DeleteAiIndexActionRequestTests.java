/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex.action;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.nullValue;

public class DeleteAiIndexActionRequestTests extends AbstractWireSerializingTestCase<DeleteAiIndexAction.Request> {

    @Override
    protected Writeable.Reader<DeleteAiIndexAction.Request> instanceReader() {
        return DeleteAiIndexAction.Request::new;
    }

    @Override
    protected DeleteAiIndexAction.Request createTestInstance() {
        return new DeleteAiIndexAction.Request(randomIdentifier(), randomIdentifier());
    }

    @Override
    protected DeleteAiIndexAction.Request mutateInstance(DeleteAiIndexAction.Request instance) {
        if (randomBoolean()) {
            return new DeleteAiIndexAction.Request(
                randomValueOtherThan(instance.id(), DeleteAiIndexActionRequestTests::randomIdentifier),
                instance.space()
            );
        }
        return new DeleteAiIndexAction.Request(
            instance.id(),
            randomValueOtherThan(instance.space(), DeleteAiIndexActionRequestTests::randomIdentifier)
        );
    }

    public void testValidate() {
        assertThat(createTestInstance().validate(), nullValue());
        assertThat(
            new DeleteAiIndexAction.Request("customer_support", null).validate().validationErrors(),
            contains("[space] is required")
        );
    }
}
