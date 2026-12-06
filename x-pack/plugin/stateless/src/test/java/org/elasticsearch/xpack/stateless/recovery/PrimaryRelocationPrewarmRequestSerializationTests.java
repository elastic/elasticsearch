/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationPrewarmAction.Request;

import java.io.IOException;

import static org.elasticsearch.xpack.stateless.commits.BccBlob.blobNameFromGeneration;
import static org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommitTestUtils.randomNonZeroPositiveLong;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class PrimaryRelocationPrewarmRequestSerializationTests extends AbstractWireSerializingTestCase<Request> {

    @Override
    protected Writeable.Reader<Request> instanceReader() {
        return Request::new;
    }

    @Override
    protected Request createTestInstance() {
        return new Request(randomShardId(), UUIDs.randomBase64UUID(), randomBlobFileWithLength(), randomBoolean());
    }

    @Override
    protected Request mutateInstance(Request instance) throws IOException {
        int i = randomIntBetween(0, 3);
        return switch (i) {
            case 0 -> new Request(
                randomValueOtherThan(instance.shardId(), PrimaryRelocationPrewarmRequestSerializationTests::randomShardId),
                instance.targetAllocationId(),
                instance.latestBccBlob(),
                instance.hasRecentIdLookup()
            );
            case 1 -> new Request(
                instance.shardId(),
                randomValueOtherThan(instance.targetAllocationId(), UUIDs::randomBase64UUID),
                instance.latestBccBlob(),
                instance.hasRecentIdLookup()
            );
            case 2 -> new Request(
                instance.shardId(),
                instance.targetAllocationId(),
                randomValueOtherThan(instance.latestBccBlob(), PrimaryRelocationPrewarmRequestSerializationTests::randomBlobFileWithLength),
                instance.hasRecentIdLookup()
            );
            case 3 -> new Request(
                instance.shardId(),
                instance.targetAllocationId(),
                instance.latestBccBlob(),
                instance.hasRecentIdLookup() == false
            );
            default -> throw new IllegalStateException("Unexpected value " + i);
        };
    }

    public void testBackwardsCompatibilityWithoutTargetAllocationId() throws IOException {
        final var request = createTestInstance();
        final var previousVersion = TransportVersionUtils.getPreviousVersion(
            TransportStatelessPrimaryRelocationPrewarmAction.STATELESS_PRIMARY_PREWARM_TARGET_ALLOCATION_ID
        );
        final var deserialized = copyInstance(request, previousVersion);
        assertThat(deserialized.targetAllocationId(), nullValue());
        assertThat(deserialized.shardId(), equalTo(request.shardId()));
        assertThat(deserialized.latestBccBlob(), equalTo(request.latestBccBlob()));
        assertThat(deserialized.hasRecentIdLookup(), equalTo(request.hasRecentIdLookup()));
    }

    private static ShardId randomShardId() {
        return new ShardId(randomAlphaOfLength(20), UUIDs.randomBase64UUID(), randomIntBetween(0, 25));
    }

    private static BlobFileWithLength randomBlobFileWithLength() {
        final var termAndGeneration = new PrimaryTermAndGeneration(randomNonNegativeLong(), randomNonZeroPositiveLong());
        return new BlobFileWithLength(
            new BccBlob(blobNameFromGeneration(termAndGeneration.generation()), termAndGeneration),
            randomNonNegativeLong()
        );
    }
}
