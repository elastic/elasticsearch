/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.termsenum;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xpack.core.termsenum.action.AllowPartialNotSupportedException;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * A coordinator must recognise the {@code allow_partial} rejection when it arrives from another node or a remote cluster, where
 * the exception has been serialized and so is no longer an instance of {@link AllowPartialNotSupportedException}.
 */
public class AllowPartialNotSupportedExceptionTests extends ESTestCase {

    public void testIsRecognisedWhenThrownLocally() {
        AllowPartialNotSupportedException e = new AllowPartialNotSupportedException();
        assertTrue(AllowPartialNotSupportedException.isCausedBy(e));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
    }

    public void testIsRecognisedAfterSerialization() throws IOException {
        Exception copy = serializeAndRead(new AllowPartialNotSupportedException());
        // The type does not survive the trip, which is why recognising it cannot rely on the class.
        assertThat(copy, not(instanceOf(AllowPartialNotSupportedException.class)));
        assertTrue(AllowPartialNotSupportedException.isCausedBy(copy));
        assertThat(ExceptionsHelperStatus.of(copy), equalTo(RestStatus.BAD_REQUEST));
    }

    public void testIsRecognisedWhenWrappedInATransportException() throws IOException {
        Exception copy = serializeAndRead(new AllowPartialNotSupportedException());
        assertTrue(AllowPartialNotSupportedException.isCausedBy(new RemoteTransportException("remote", copy)));
    }

    public void testOtherFailuresAreNotRecognised() throws IOException {
        assertFalse(AllowPartialNotSupportedException.isCausedBy(null));
        assertFalse(AllowPartialNotSupportedException.isCausedBy(new IllegalArgumentException("unrelated")));
        assertFalse(AllowPartialNotSupportedException.isCausedBy(serializeAndRead(new IllegalArgumentException("unrelated"))));
        assertFalse(AllowPartialNotSupportedException.isCausedBy(new RemoteTransportException("remote", new IllegalStateException())));
    }

    private static Exception serializeAndRead(Exception exception) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeException(exception);
            try (StreamInput in = out.bytes().streamInput()) {
                return in.readException();
            }
        }
    }

    /** The status a REST layer would report for {@code e}. */
    private static final class ExceptionsHelperStatus {
        static RestStatus of(Exception e) {
            return e instanceof ElasticsearchException ee ? ee.status() : RestStatus.INTERNAL_SERVER_ERROR;
        }
    }
}
