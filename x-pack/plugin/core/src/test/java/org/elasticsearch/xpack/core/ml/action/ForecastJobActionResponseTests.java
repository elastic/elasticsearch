/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.ml.action;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.xpack.core.ml.action.ForecastJobAction.Response;

public class ForecastJobActionResponseTests extends AbstractWireSerializingTestCase<Response> {

    @Override
    protected Response createTestInstance() {
        return new Response(randomBoolean(), randomAlphaOfLength(20));
    }

    @Override
    protected Response mutateInstance(Response instance) {
        return switch (between(0, 1)) {
            case 0 -> new Response(instance.isAcknowledged() == false, instance.getForecastId());
            case 1 -> new Response(
                instance.isAcknowledged(),
                randomValueOtherThan(instance.getForecastId(), () -> randomAlphaOfLength(20))
            );
            default -> throw new AssertionError("Illegal randomisation branch");
        };
    }

    @Override
    protected Writeable.Reader<Response> instanceReader() {
        return Response::new;
    }
}
