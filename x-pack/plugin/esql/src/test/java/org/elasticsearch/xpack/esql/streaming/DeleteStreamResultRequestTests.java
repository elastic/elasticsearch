/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests {@link DeleteStreamResultRequest}: the validation of the id, and that it is sent between nodes, as the delete is forwarded.
 */
public class DeleteStreamResultRequestTests extends ESTestCase {

    private static DeleteStreamResultRequest createTestInstance() {
        return new DeleteStreamResultRequest(StreamIdTests.randomStreamId().encoded());
    }

    public void testSerialization() throws IOException {
        DeleteStreamResultRequest request = createTestInstance();
        assertThat(copyWriteable(request, writableRegistry(), DeleteStreamResultRequest::new), equalTo(request));
    }

    public void testIdIsRequired() {
        for (String missing : new String[] { null, "" }) {
            ActionRequestValidationException e = new DeleteStreamResultRequest(missing).validate();
            assertThat(e, notNullValue());
            assertThat(e.getMessage(), containsString("id is required"));
        }
    }

    /** The request does not decode the id. Whether it names a stream is decided by the action, which answers not found if it does not. */
    public void testAnyNonEmptyIdIsValid() {
        assertThat(new DeleteStreamResultRequest(randomAlphaOfLengthBetween(1, 20)).validate(), nullValue());
        assertThat(createTestInstance().validate(), nullValue());
    }
}
