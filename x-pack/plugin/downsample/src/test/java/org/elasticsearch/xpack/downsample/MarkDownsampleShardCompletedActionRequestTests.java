/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.downsample;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.downsample.MarkDownsampleShardCompletedAction.Request;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class MarkDownsampleShardCompletedActionRequestTests extends AbstractWireSerializingTestCase<Request> {

    @Override
    protected Writeable.Reader<Request> instanceReader() {
        return Request::new;
    }

    @Override
    protected Request createTestInstance() {
        return randomRequest(between(0, Integer.MAX_VALUE));
    }

    @Override
    protected Request mutateInstance(Request in) {
        var timeout = in.masterNodeTimeout();
        var indexName = in.targetIndex().getName();
        var indexUuid = in.targetIndex().getUUID();
        var shardId = in.shardId();
        switch (between(0, 3)) {
            case 0 -> timeout = randomValueOtherThan(in.masterNodeTimeout(), ESTestCase::randomPositiveTimeValue);
            case 1 -> indexName = randomAlphaOfLength(11);
            case 2 -> indexUuid = randomUUID();
            case 3 -> shardId = randomValueOtherThan(shardId, () -> randomIntBetween(0, 100));
            default -> throw new AssertionError("unexpected mutation");
        }
        return new Request(timeout, new Index(indexName, indexUuid), shardId);
    }

    public void testNullTargetIndexIsRejected() {
        expectThrows(NullPointerException.class, () -> new Request(TimeValue.THIRTY_SECONDS, null, 0));
    }

    public void testValidateAcceptsNonNegativeShardId() {
        assertThat(randomRequest(between(0, Integer.MAX_VALUE)).validate(), nullValue());
    }

    public void testValidateRejectsNegativeShardId() {
        final int shardId = -between(1, Integer.MAX_VALUE);

        final ActionRequestValidationException e = randomRequest(shardId).validate();

        assertThat(e, notNullValue());
        assertThat(e.validationErrors(), hasSize(1));
        assertThat(e.validationErrors().getFirst(), containsString("shard id must not be negative but was [" + shardId + "]"));
    }

    private static Request randomRequest(int shardId) {
        return new Request(randomPositiveTimeValue(), new Index(randomAlphaOfLengthBetween(3, 10), randomUUID()), shardId);
    }
}
