/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;

import static org.hamcrest.Matchers.equalTo;

public class PutAiIndexActionResponseTests extends AbstractBWCWireSerializationTestCase<PutAiIndexAction.Response> {

    @Override
    protected Writeable.Reader<PutAiIndexAction.Response> instanceReader() {
        return PutAiIndexAction.Response::new;
    }

    @Override
    protected PutAiIndexAction.Response createTestInstance() {
        return new PutAiIndexAction.Response(randomFrom(DocWriteResponse.Result.values()));
    }

    @Override
    protected PutAiIndexAction.Response mutateInstance(PutAiIndexAction.Response instance) {
        return new PutAiIndexAction.Response(randomValueOtherThan(instance.result, () -> randomFrom(DocWriteResponse.Result.values())));
    }

    @Override
    protected PutAiIndexAction.Response mutateInstanceForVersion(PutAiIndexAction.Response instance, TransportVersion version) {
        return instance;
    }

    public void testToXContent() {
        PutAiIndexAction.Response created = new PutAiIndexAction.Response(DocWriteResponse.Result.CREATED);
        assertThat(Strings.toString(created), equalTo("{\"result\":\"created\"}"));
        assertThat(created.status(), equalTo(RestStatus.CREATED));

        PutAiIndexAction.Response updated = new PutAiIndexAction.Response(DocWriteResponse.Result.UPDATED);
        assertThat(Strings.toString(updated), equalTo("{\"result\":\"updated\"}"));
        assertThat(updated.status(), equalTo(RestStatus.OK));
    }
}
