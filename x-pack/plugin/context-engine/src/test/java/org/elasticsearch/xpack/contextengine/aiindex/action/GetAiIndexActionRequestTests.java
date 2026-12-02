/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.nullValue;

public class GetAiIndexActionRequestTests extends AbstractBWCWireSerializationTestCase<GetAiIndexAction.Request> {

    @Override
    protected Writeable.Reader<GetAiIndexAction.Request> instanceReader() {
        return GetAiIndexAction.Request::new;
    }

    @Override
    protected GetAiIndexAction.Request createTestInstance() {
        return new GetAiIndexAction.Request(randomIdentifier(), randomIdentifier());
    }

    @Override
    protected GetAiIndexAction.Request mutateInstance(GetAiIndexAction.Request instance) {
        if (randomBoolean()) {
            return new GetAiIndexAction.Request(
                randomValueOtherThan(instance.id(), GetAiIndexActionRequestTests::randomIdentifier),
                instance.space()
            );
        }
        return new GetAiIndexAction.Request(
            instance.id(),
            randomValueOtherThan(instance.space(), GetAiIndexActionRequestTests::randomIdentifier)
        );
    }

    @Override
    protected GetAiIndexAction.Request mutateInstanceForVersion(GetAiIndexAction.Request instance, TransportVersion version) {
        return instance;
    }

    public void testValidate() {
        assertThat(createTestInstance().validate(), nullValue());
        assertThat(new GetAiIndexAction.Request("customer_support", null).validate().validationErrors(), contains("[space] is required"));
    }
}
