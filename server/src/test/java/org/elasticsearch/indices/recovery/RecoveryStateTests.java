/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.indices.recovery;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.recovery.RecoveryState.Stage;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.Map;

import static java.util.Collections.emptySet;
import static org.elasticsearch.indices.recovery.RecoveryState.RECOVERY_LOCAL_RETRY_COUNT_REMOVED_TRANSPORT_VERSION;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;

public class RecoveryStateTests extends ESTestCase {

    public void testCannotTransitionToCreatedStage() {
        final var state = createRecoveryState();
        state.setStage(Stage.INIT);

        final AssertionError error = expectThrows(AssertionError.class, () -> state.setStage(Stage.CREATED));
        assertThat(error.getMessage(), containsString("can't move recovery to stage [CREATED]"));
        assertThat(state.getStage(), equalTo(Stage.INIT));
    }

    public void testTimerOnlyStartsWhenRecoveryStarts() {
        final var state = createRecoveryState();
        assertThat("a queued recovery has no start time", state.getTimer().startTime(), equalTo(0L));
        assertThat("a queued recovery has not accrued any time", state.getTimer().time(), equalTo(0L));

        state.setStage(Stage.INIT);

        assertThat(state.getStage(), equalTo(Stage.INIT));
        assertThat(state.getTimer().startTime(), greaterThan(0L));
    }

    public void testReinitializingDoesNotRestartTimer() {
        final var state = createRecoveryState();
        state.setStage(Stage.INIT);
        final var startTime = state.getTimer().startTime();

        state.setStage(Stage.INIT);
        assertThat(state.getTimer().startTime(), equalTo(startTime));

        assertThat(state.reset().getTimer().startTime(), equalTo(startTime));
    }

    public void testQueuedRecoveryReportsZeroTimingsInXContent() throws IOException {
        final var state = createRecoveryState();
        assertThat(longField(state, "start_time_in_millis"), equalTo(0L));
        assertThat(longField(state, "total_time_in_millis"), equalTo(0L));

        state.setStage(Stage.INIT);
        assertThat(longField(state, "start_time_in_millis"), greaterThan(0L));
    }

    /**
     * local_retries is no longer tracked, but the field stays in the {@code GET /_recovery} response for BwC; this only
     * exercises that it's still there and hardcoded to zero, not any actual retry-counting behavior.
     */
    public void testLocalRetriesIsAlwaysZeroInXContent() throws IOException {
        final var state = createRecoveryState();
        assertThat(longField(state, "local_retries"), equalTo(0L));
    }

    public void testCreatedStageIsDowngradedToInitForOldNodes() throws IOException {
        final var createdStageVersion = TransportVersion.fromName("recovery_stage_created");
        final var state = createRecoveryState();

        assertThat(
            serializeDeserialize(state, TransportVersionUtils.getPreviousVersion(createdStageVersion)).getStage(),
            equalTo(Stage.INIT)
        );
        assertThat(
            serializeDeserialize(state, TransportVersionUtils.randomVersionSupporting(createdStageVersion)).getStage(),
            equalTo(Stage.CREATED)
        );
    }

    /**
     * An older peer may still send a real local-retries value ahead of several other fields;
     * verify it's discarded without corrupting the rest of the message.
     */
    public void testDiscardsLegacyLocalRetriesFromOlderNode() throws IOException {
        final var state = createRecoveryState();
        final var versionBeforeRemoval = TransportVersionUtils.getPreviousVersion(RECOVERY_LOCAL_RETRY_COUNT_REMOVED_TRANSPORT_VERSION);

        final var out = new BytesStreamOutput();
        out.setTransportVersion(versionBeforeRemoval);
        state.getTimer().writeTo(out);
        out.writeByte(state.getStage().id());
        out.writeVInt(randomIntBetween(1, 10)); // a real legacy value, unlike the 0 our own writeTo would send
        state.getShardId().writeTo(out);
        state.getRecoverySource().writeTo(out);
        state.getRecoveryPriority().writeTo(out);
        state.getTargetNode().writeTo(out);
        out.writeOptionalWriteable(state.getSourceNode());
        state.getIndex().writeTo(out);
        state.getTranslog().writeTo(out);
        state.getVerifyIndex().writeTo(out);
        out.writeBoolean(state.getPrimary());

        final var in = out.bytes().streamInput();
        in.setTransportVersion(versionBeforeRemoval);
        final var copy = RecoveryState.readRecoveryState(in);
        assertThat(copy.getTimer().startTime(), equalTo(state.getTimer().startTime()));
        assertThat(copy.getTimer().stopTime(), equalTo(state.getTimer().stopTime()));
        assertThat(copy.getTimer().time(), equalTo(state.getTimer().time()));
        assertThat(copy.getStage(), equalTo(state.getStage()));
        assertThat(copy.getLocalRetries(), equalTo(0));
        assertThat(copy.getShardId(), equalTo(state.getShardId()));
        assertThat(copy.getRecoverySource(), equalTo(state.getRecoverySource()));
        assertThat(copy.getRecoveryPriority(), equalTo(state.getRecoveryPriority()));
        assertThat(copy.getTargetNode(), equalTo(state.getTargetNode()));
        assertThat(copy.getSourceNode(), equalTo(state.getSourceNode()));
        assertThat(copy.getIndex().totalFileCount(), equalTo(state.getIndex().totalFileCount()));
        assertThat(copy.getTranslog().totalOperations(), equalTo(state.getTranslog().totalOperations()));
        assertThat(copy.getVerifyIndex().checkIndexTime(), equalTo(state.getVerifyIndex().checkIndexTime()));
        assertThat(copy.getPrimary(), equalTo(state.getPrimary()));
        assertThat(in.available(), equalTo(0));
    }

    /**
     * Once both ends are new enough to no longer send this field at all ({@code recovery_local_retry_count_removed}),
     * confirm nothing extra is written on the wire for it.
     */
    public void testWritesNothingForLocalRetriesOnceRemoved() throws IOException {
        final var state = createRecoveryState();
        final var versionAfterRemoval = RecoveryState.RECOVERY_LOCAL_RETRY_COUNT_REMOVED_TRANSPORT_VERSION;

        final var out = new BytesStreamOutput();
        out.setTransportVersion(versionAfterRemoval);
        state.writeTo(out);

        final var expected = new BytesStreamOutput();
        expected.setTransportVersion(versionAfterRemoval);
        state.getTimer().writeTo(expected);
        expected.writeByte(state.getStage().id());
        // no local-retries write at all once removed
        state.getShardId().writeTo(expected);
        state.getRecoverySource().writeTo(expected);
        state.getRecoveryPriority().writeTo(expected);
        state.getTargetNode().writeTo(expected);
        expected.writeOptionalWriteable(state.getSourceNode());
        state.getIndex().writeTo(expected);
        state.getTranslog().writeTo(expected);
        state.getVerifyIndex().writeTo(expected);
        expected.writeBoolean(state.getPrimary());

        assertThat(BytesReference.toBytes(out.bytes()), equalTo(BytesReference.toBytes(expected.bytes())));
    }

    private static RecoveryState createRecoveryState() {
        final var discoveryNode = DiscoveryNodeUtils.builder(randomUUID()).roles(emptySet()).build();
        final var shardRouting = TestShardRouting.newShardRouting(
            new ShardId(randomIndexName(), randomUUID(), 0),
            discoveryNode.getId(),
            randomBoolean(),
            ShardRoutingState.INITIALIZING
        );
        final var state = new RecoveryState(
            shardRouting,
            discoveryNode,
            shardRouting.recoverySource().getType() == RecoverySource.Type.PEER ? discoveryNode : null
        );
        assertThat(state.getStage(), equalTo(Stage.CREATED));
        return state;
    }

    private RecoveryState serializeDeserialize(RecoveryState state, TransportVersion version) throws IOException {
        return copyWriteable(state, writableRegistry(), RecoveryState::readRecoveryState, version);
    }

    private static long longField(RecoveryState state, String field) throws IOException {
        final var value = toXContentMap(state).get(field);
        assertThat(field + " must be present in the response", value, instanceOf(Number.class));
        return ((Number) value).longValue();
    }

    private static Map<String, Object> toXContentMap(RecoveryState state) throws IOException {
        try (var builder = JsonXContent.contentBuilder()) {
            builder.startObject();
            state.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();
            return XContentHelper.convertToMap(BytesReference.bytes(builder), false, XContentType.JSON).v2();
        }
    }
}
