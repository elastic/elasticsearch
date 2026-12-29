/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ccr.action;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.nullValue;

public class ShardChangesRequestTests extends AbstractWireSerializingTestCase<ShardChangesAction.Request> {

    @Override
    protected ShardChangesAction.Request createTestInstance() {
        ShardChangesAction.Request request = new ShardChangesAction.Request(new ShardId("_index", "_indexUUID", 0), randomAlphaOfLength(4));
        request.setMaxOperationCount(randomIntBetween(0, Integer.MAX_VALUE));
        request.setFromSeqNo(randomNonNegativeLong());
        return request;
    }

    @Override
    protected ShardChangesAction.Request mutateInstance(ShardChangesAction.Request instance) {
        ShardId shardId = instance.getShard();
        String expectedHistoryUUID = instance.getExpectedHistoryUUID();
        long fromSeqNo = instance.getFromSeqNo();
        int maxOperationCount = instance.getMaxOperationCount();
        TimeValue pollTimeout = instance.getPollTimeout();
        ByteSizeValue maxBatchSize = instance.getMaxBatchSize();

        switch (between(0, 5)) {
            case 0 -> shardId = new ShardId(shardId.getIndex(), shardId.id() + 1);
            case 1 -> expectedHistoryUUID = randomValueOtherThan(expectedHistoryUUID, () -> randomAlphaOfLength(4));
            case 2 -> fromSeqNo = randomValueOtherThan(fromSeqNo, ESTestCase::randomNonNegativeLong);
            case 3 -> maxOperationCount = randomValueOtherThan(maxOperationCount, () -> randomIntBetween(0, Integer.MAX_VALUE));
            case 4 -> pollTimeout = randomValueOtherThan(pollTimeout, () -> TimeValue.timeValueMillis(randomIntBetween(1, 60_000)));
            case 5 -> maxBatchSize = randomValueOtherThan(maxBatchSize, () -> ByteSizeValue.ofBytes(randomLongBetween(1, 1024 * 1024)));
            default -> throw new AssertionError("Illegal randomisation branch");
        }

        ShardChangesAction.Request mutated = new ShardChangesAction.Request(shardId, expectedHistoryUUID);
        mutated.setFromSeqNo(fromSeqNo);
        mutated.setMaxOperationCount(maxOperationCount);
        mutated.setPollTimeout(pollTimeout);
        mutated.setMaxBatchSize(maxBatchSize);
        return mutated;
    }

    @Override
    protected Writeable.Reader<ShardChangesAction.Request> instanceReader() {
        return ShardChangesAction.Request::new;
    }

    public void testValidate() {
        ShardChangesAction.Request request = new ShardChangesAction.Request(new ShardId("_index", "_indexUUID", 0), "uuid");
        request.setFromSeqNo(-1);
        assertThat(request.validate().getMessage(), containsString("fromSeqNo [-1] cannot be lower than 0"));

        request.setFromSeqNo(0);
        request.setMaxOperationCount(-1);
        assertThat(request.validate().getMessage(), containsString("maxOperationCount [-1] cannot be lower than 0"));

        request.setMaxOperationCount(8);
        assertThat(request.validate(), nullValue());
    }
}
