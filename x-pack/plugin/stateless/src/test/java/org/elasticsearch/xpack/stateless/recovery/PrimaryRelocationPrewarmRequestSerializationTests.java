/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.recovery.TransportStatelessPrimaryRelocationPrewarmAction.Request;

import java.io.IOException;
import java.util.Objects;

import static org.elasticsearch.xpack.stateless.commits.BccBlob.blobNameFromGeneration;
import static org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommitTestUtils.randomNonZeroPositiveLong;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class PrimaryRelocationPrewarmRequestSerializationTests extends AbstractWireSerializingTestCase<
    PrimaryRelocationPrewarmRequestSerializationTests.Wrapper> {

    @Override
    protected Writeable.Reader<Wrapper> instanceReader() {
        return Wrapper::new;
    }

    @Override
    protected Wrapper createTestInstance() {
        return new Wrapper(new Request(randomShardId(), UUIDs.randomBase64UUID(), randomBlobFileWithLength(), randomBoolean()));
    }

    @Override
    protected Wrapper mutateInstance(Wrapper instance) throws IOException {
        final var request = instance.request;
        int i = randomIntBetween(0, 3);
        return new Wrapper(switch (i) {
            case 0 -> new Request(
                randomValueOtherThan(request.shardId(), PrimaryRelocationPrewarmRequestSerializationTests::randomShardId),
                request.targetAllocationId(),
                request.latestBccBlob(),
                request.hasRecentIdLookup()
            );
            case 1 -> new Request(
                request.shardId(),
                randomValueOtherThan(request.targetAllocationId(), UUIDs::randomBase64UUID),
                request.latestBccBlob(),
                request.hasRecentIdLookup()
            );
            case 2 -> new Request(
                request.shardId(),
                request.targetAllocationId(),
                randomValueOtherThan(request.latestBccBlob(), PrimaryRelocationPrewarmRequestSerializationTests::randomBlobFileWithLength),
                request.hasRecentIdLookup()
            );
            case 3 -> new Request(
                request.shardId(),
                request.targetAllocationId(),
                request.latestBccBlob(),
                request.hasRecentIdLookup() == false
            );
            default -> throw new IllegalStateException("Unexpected value " + i);
        });
    }

    public void testBackwardsCompatibilityWithoutTargetAllocationId() throws IOException {
        final var request = createTestInstance().request;
        final var previousVersion = TransportVersionUtils.getPreviousVersion(
            TransportStatelessPrimaryRelocationPrewarmAction.STATELESS_PRIMARY_PREWARM_TARGET_ALLOCATION_ID
        );
        final var deserialized = copyInstance(new Wrapper(request), previousVersion).request;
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

    static final class Wrapper implements Writeable {
        private final Request request;

        Wrapper(Request request) {
            this.request = request;
        }

        Wrapper(StreamInput in) throws IOException {
            this.request = new Request(in);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            request.writeTo(out);
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) return true;
            if (other == null || getClass() != other.getClass()) return false;
            final var otherRequest = ((Wrapper) other).request;
            return Objects.equals(request.shardId(), otherRequest.shardId())
                && Objects.equals(request.targetAllocationId(), otherRequest.targetAllocationId())
                && Objects.equals(request.latestBccBlob(), otherRequest.latestBccBlob())
                && request.hasRecentIdLookup() == otherRequest.hasRecentIdLookup();
        }

        @Override
        public int hashCode() {
            return Objects.hash(request.shardId(), request.targetAllocationId(), request.latestBccBlob(), request.hasRecentIdLookup());
        }

        @Override
        public String toString() {
            return "Request[shardId="
                + request.shardId()
                + ", targetAllocationId="
                + request.targetAllocationId()
                + ", latestBccBlob="
                + request.latestBccBlob()
                + ", hasRecentIdLookup="
                + request.hasRecentIdLookup()
                + ']';
        }
    }
}
