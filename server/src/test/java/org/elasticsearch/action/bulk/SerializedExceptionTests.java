/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;

import static org.elasticsearch.common.xcontent.XContentHelper.toXContent;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertToXContentEquivalent;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class SerializedExceptionTests extends ESTestCase {

    /**
     * The stand-in behaves as the cause it holds, except that it reads back a new copy of it each time, without a stack trace.
     */
    public void testStandsInForTheSerializedCause() throws IOException {
        final Exception cause = randomCause();
        final SerializedException standIn = serialize(cause);

        final Exception readCause = standIn.getCause();
        assertThat(readCause, not(sameInstance(cause)));
        assertThat(readCause, not(sameInstance(standIn.getCause())));
        assertThat(readCause.getClass(), equalTo(cause.getClass()));
        assertThat(ExceptionsHelper.unwrapCause(standIn).getClass(), equalTo(cause.getClass()));
        assertThat(standIn.getMessage(), equalTo(cause.getMessage()));
        assertThat(standIn.toString(), equalTo(cause.toString()));
        for (Throwable t = standIn; t != null; t = t.getCause()) {
            assertThat(t.getStackTrace().length, equalTo(0));
        }
    }

    /**
     * A failure that holds the stand-in, and the status of the original cause, renders as a failure that holds the original cause.
     */
    public void testFailureRendersAsTheOriginal() throws IOException {
        final Exception cause = randomCause();
        final BulkItemResponse.Failure original = new BulkItemResponse.Failure(
            "index",
            randomBoolean() ? "id" : null,
            cause,
            randomFrom(IndexDocFailureStoreStatus.values())
        );
        if (randomBoolean()) {
            original.setFailureStoreCause(new ElasticsearchException("failure store failure"));
        }
        final BulkItemResponse.Failure failure = new BulkItemResponse.Failure(
            original.getIndex(),
            original.getId(),
            serialize(cause),
            original.getStatus()
        );
        failure.setFailureStoreStatus(original.getFailureStoreStatus());
        failure.setFailureStoreCause(original.getFailureStoreCause());

        assertThat(failure.getMessage(), equalTo(original.getMessage()));
        // stack traces are skipped by default, and are never rendered for an item failure
        final XContentType xContentType = randomFrom(XContentType.values());
        final DocWriteRequest.OpType opType = randomFrom(DocWriteRequest.OpType.values());
        assertToXContentEquivalent(
            toXContent(BulkItemResponse.failure(1, opType, original), xContentType, ToXContent.EMPTY_PARAMS, false),
            toXContent(BulkItemResponse.failure(1, opType, failure), xContentType, ToXContent.EMPTY_PARAMS, false),
            xContentType
        );
        assertToXContentEquivalent(
            toXContent(original, xContentType, ToXContent.EMPTY_PARAMS, false),
            toXContent(failure, xContentType, ToXContent.EMPTY_PARAMS, false),
            xContentType
        );
    }

    private static Exception randomCause() {
        return switch (between(0, 2)) {
            case 0 -> new VersionConflictEngineException(new ShardId("index", "_na_", 0), "id", "document already exists");
            case 1 -> new ElasticsearchException("outer", new IllegalArgumentException("inner"));
            case 2 -> new IllegalStateException("not an elasticsearch exception");
            default -> throw new AssertionError();
        };
    }

    private static SerializedException serialize(Exception cause) throws IOException {
        final BytesStreamOutput out = new BytesStreamOutput();
        ElasticsearchException.writeExceptionWithoutStackTrace(cause, out);
        return new SerializedException(out.bytes());
    }
}
