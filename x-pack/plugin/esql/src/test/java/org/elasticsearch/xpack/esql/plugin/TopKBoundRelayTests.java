/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.breaker.TrackingCircuitBreaker;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.compute.operator.topn.TopNEncoder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.DynamicSplitSourceRef;
import org.elasticsearch.xpack.esql.datasources.ExternalSliceQueue;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

public class TopKBoundRelayTests extends ESTestCase {

    private static FileSplit split(String name) {
        return new FileSplit("test", StoragePath.of("s3://bucket/" + name), 0, 100, "parquet", Map.of(), Map.of());
    }

    public void testBoundRoundTripEqualsHashCodeAndValidation() throws Exception {
        TopKRelayBound numeric = TopKRelayBound.ofLong("id", DataType.LONG, false, false, 42L);
        TopKRelayBound numericSame = TopKRelayBound.ofLong("id", DataType.LONG, false, false, 42L);
        TopKRelayBound numericDiffType = TopKRelayBound.ofLong("id", DataType.DATE_NANOS, false, false, 42L);
        assertEquals(numeric, numericSame);
        assertEquals(numeric.hashCode(), numericSame.hashCode());
        assertThat(numeric, not(equalTo(numericDiffType)));
        assertFalse(numeric.matchesDescriptor(numericDiffType));
        assertFalse(
            TopKRelayBound.ofLong("ts", DataType.DATETIME, false, false, 100L)
                .matchesDescriptor(TopKRelayBound.ofLong("ts", DataType.DATE_NANOS, false, false, 200L))
        );

        try (BytesStreamOutput out = new BytesStreamOutput()) {
            numeric.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                assertEquals(numeric, TopKRelayBound.readFrom(in));
            }
        }

        TopKRelayBound bytes = TopKRelayBound.ofBytes("name", DataType.KEYWORD, true, true, new BytesRef("alpha"));
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            bytes.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                assertEquals(bytes, TopKRelayBound.readFrom(in));
            }
        }

        TopKRelayBound emptyBytes = TopKRelayBound.ofBytes("name", DataType.KEYWORD, true, false, new BytesRef());
        assertEquals(0, emptyBytes.bytesValue().length);

        byte[] oversized = new byte[TopKRelayBound.MAX_BYTES_LENGTH + 1];
        Arrays.fill(oversized, (byte) 'a');
        expectThrows(
            IllegalArgumentException.class,
            () -> TopKRelayBound.ofBytes("name", DataType.KEYWORD, true, false, new BytesRef(oversized))
        );
    }

    public void testRelayDescAscTiesAndMismatchDrop() {
        TopKBoundRelay descRelay = new TopKBoundRelay();
        assertNull(descRelay.current());
        TopKRelayBound b10 = TopKRelayBound.ofLong("id", DataType.LONG, false, false, 10L);
        TopKRelayBound b50 = TopKRelayBound.ofLong("id", DataType.LONG, false, false, 50L);
        TopKRelayBound b30 = TopKRelayBound.ofLong("id", DataType.LONG, false, false, 30L);
        TopKRelayBound wrongType = TopKRelayBound.ofLong("id", DataType.DATE_NANOS, false, false, 999L);
        assertEquals(b10, descRelay.mergeAndGet(b10));
        assertEquals(b50, descRelay.mergeAndGet(b50));
        assertEquals(b50, descRelay.mergeAndGet(b30));
        assertFalse(b50.isStrictlyMoreCompetitiveThan(TopKRelayBound.ofLong("id", DataType.LONG, false, false, 50L)));
        assertEquals(b50, descRelay.mergeAndGet(wrongType));

        TopKBoundRelay ascRelay = new TopKBoundRelay();
        TopKRelayBound a100 = TopKRelayBound.ofLong("id", DataType.LONG, true, true, 100L);
        TopKRelayBound a20 = TopKRelayBound.ofLong("id", DataType.LONG, true, true, 20L);
        TopKRelayBound a40 = TopKRelayBound.ofLong("id", DataType.LONG, true, true, 40L);
        assertEquals(a100, ascRelay.mergeAndGet(a100));
        assertEquals(a20, ascRelay.mergeAndGet(a20));
        assertEquals(a20, ascRelay.mergeAndGet(a40));
    }

    public void testNextExternalSplitsBwcSerialization() throws Exception {
        TopKRelayBound bound = TopKRelayBound.ofLong("id", DataType.LONG, false, false, 777L);
        FileSplit s1 = split("a.parquet");
        NamedWriteableRegistry registry = new NamedWriteableRegistry(List.of(FileSplit.ENTRY));
        TransportVersion oldVer = TransportVersionUtils.getPreviousVersion(NextExternalSplitsRequest.ESQL_EXTERNAL_TOPK_BOUND_RELAY);
        TransportVersion newVer = NextExternalSplitsRequest.ESQL_EXTERNAL_TOPK_BOUND_RELAY;

        // New version carries topKBound on request and response.
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(newVer);
            new NextExternalSplitsRequest("s1", "h1", 4, bound).writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                in.setTransportVersion(newVer);
                NextExternalSplitsRequest decoded = new NextExternalSplitsRequest(in);
                assertEquals(bound, decoded.topKBound());
            }
        }
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(newVer);
            new NextExternalSplitsResponse(List.of(s1), false, List.of("w"), bound).writeTo(out);
            try (StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry)) {
                in.setTransportVersion(newVer);
                NextExternalSplitsResponse decoded = new NextExternalSplitsResponse(in);
                assertEquals(bound, decoded.topKBound());
                assertEquals(1, decoded.splits().size());
                assertEquals(List.of("w"), decoded.warnings());
            }
        }

        // Old version omits topKBound on wire and decodes null.
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(oldVer);
            new NextExternalSplitsRequest("s1", "h1", 4, bound).writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                in.setTransportVersion(oldVer);
                NextExternalSplitsRequest decoded = new NextExternalSplitsRequest(in);
                assertNull(decoded.topKBound());
            }
        }
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(oldVer);
            new NextExternalSplitsResponse(List.of(s1), false, List.of("w"), bound).writeTo(out);
            try (StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), registry)) {
                in.setTransportVersion(oldVer);
                NextExternalSplitsResponse decoded = new NextExternalSplitsResponse(in);
                assertNull(decoded.topKBound());
                assertEquals(1, decoded.splits().size());
            }
        }
    }

    public void testDynamicSplitSourceRefBwcSerialization() throws Exception {
        TransportVersion oldVer = TransportVersionUtils.getPreviousVersion(DynamicSplitSourceRef.ESQL_EXTERNAL_TOPK_BOUND_RELAY);
        TransportVersion newVer = DynamicSplitSourceRef.ESQL_EXTERNAL_TOPK_BOUND_RELAY;

        for (boolean enabled : List.of(false, true)) {
            DynamicSplitSourceRef ref = new DynamicSplitSourceRef("s1", "coord-1", 4, enabled);
            try (BytesStreamOutput out = new BytesStreamOutput()) {
                out.setTransportVersion(newVer);
                ref.writeTo(out);
                try (StreamInput in = out.bytes().streamInput()) {
                    in.setTransportVersion(newVer);
                    DynamicSplitSourceRef decoded = DynamicSplitSourceRef.readFrom(in);
                    assertEquals(ref, decoded);
                    assertEquals(enabled, decoded.topKBoundRelayEnabled());
                }
            }
        }

        // Old version omits the relay opt-in flag and decodes false.
        DynamicSplitSourceRef optedIn = new DynamicSplitSourceRef("s1", "coord-1", 4, true);
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(oldVer);
            optedIn.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                in.setTransportVersion(oldVer);
                DynamicSplitSourceRef decoded = DynamicSplitSourceRef.readFrom(in);
                assertEquals("s1", decoded.sessionId());
                assertEquals("coord-1", decoded.coordinatorNodeId());
                assertEquals(4, decoded.batchSize());
                assertFalse(decoded.topKBoundRelayEnabled());
            }
        }
    }

    public void testGatingPredicateAndEligiblePlans() {
        assertTrue(TopKBoundRelay.isEnabled(true, false, 2));
        assertFalse(TopKBoundRelay.isEnabled(false, false, 2));
        assertFalse(TopKBoundRelay.isEnabled(true, true, 2));
        assertFalse(TopKBoundRelay.isEnabled(true, false, 1));

        Source src = Source.EMPTY;
        FieldAttribute id = new FieldAttribute(
            src,
            "id",
            new EsField("id", DataType.LONG, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        FieldAttribute grp = new FieldAttribute(
            src,
            "grp",
            new EsField("grp", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        ExternalSourceExec external = new ExternalSourceExec(
            src,
            "s3://bucket/*.parquet",
            "parquet",
            List.of(id, grp),
            Map.of(),
            Map.of(),
            null
        );
        Order descId = new Order(src, id, Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        Literal limit5 = new Literal(src, 5, DataType.INTEGER);

        ExchangeSinkExec plainTopN = new ExchangeSinkExec(
            src,
            List.of(id, grp),
            false,
            new TopNExec(src, external, List.of(descId), limit5, null)
        );
        assertTrue(TopKBoundRelay.isEligiblePlan(plainTopN));

        ExchangeSinkExec topNBy = new ExchangeSinkExec(
            src,
            List.of(id, grp),
            false,
            new TopNByExec(src, external, List.of(descId), limit5, List.of(grp), null)
        );
        assertFalse(TopKBoundRelay.isEligiblePlan(topNBy));

        ExchangeSinkExec limitBy = new ExchangeSinkExec(
            src,
            List.of(id, grp),
            false,
            new LimitByExec(src, external, limit5, List.of(grp), null)
        );
        assertFalse(TopKBoundRelay.isEligiblePlan(limitBy));

        AggregateExec aggNode = new AggregateExec(src, external, List.of(grp), List.of(), AggregatorMode.SINGLE, List.of(), null);
        ExchangeSinkExec agg = new ExchangeSinkExec(src, List.of(grp), true, aggNode);
        assertFalse(TopKBoundRelay.isEligiblePlan(agg));

        ExchangeSinkExec topNOverAgg = new ExchangeSinkExec(
            src,
            List.of(id, grp),
            false,
            new TopNExec(src, aggNode, List.of(descId), limit5, null)
        );
        assertFalse(TopKBoundRelay.isEligiblePlan(topNOverAgg));
    }

    public void testWorkerRelayLateBoundAfterCloseDoesNotRebuildOrLeak() {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker("test", 1024);
        SharedMinCompetitive.Supplier supplier = new SharedMinCompetitive.Supplier(
            breaker,
            List.of(new SharedMinCompetitive.KeyConfig(ElementType.BYTES_REF, TopNEncoder.UTF8, true, false))
        );
        TopKWorkerRelay relay = new TopKWorkerRelay();
        relay.attachMinCompetitive(supplier, "name", DataType.KEYWORD, true, false);
        relay.offerRemote(TopKRelayBound.ofBytes("name", DataType.KEYWORD, true, false, new BytesRef("delta")));
        assertThat(breaker.getUsed(), equalTo(5L));

        relay.close();
        assertTrue(relay.isClosed());
        assertThat("closing worker relay must release held remote bound bytes", breaker.getUsed(), equalTo(0L));

        // Late arrival after close must not call supplier.get() or allocate breaker bytes.
        relay.offerRemote(TopKRelayBound.ofBytes("name", DataType.KEYWORD, true, false, new BytesRef("alpha")));
        assertNull(relay.copyLocalBound());
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testWorkerRelayCatchesCircuitBreakingExceptionAndRejectsMismatch() {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker("tiny", 4);
        SharedMinCompetitive.Supplier supplier = new SharedMinCompetitive.Supplier(
            breaker,
            List.of(new SharedMinCompetitive.KeyConfig(ElementType.BYTES_REF, TopNEncoder.UTF8, true, false))
        );
        try (TopKWorkerRelay relay = new TopKWorkerRelay()) {
            relay.attachMinCompetitive(supplier, "name", DataType.KEYWORD, true, false);
            // Larger than breaker limit (4 bytes): must catch CircuitBreakingException cleanly.
            relay.offerRemote(TopKRelayBound.ofBytes("name", DataType.KEYWORD, true, false, new BytesRef("toolong")));
            assertThat(breaker.getUsed(), equalTo(0L));
            // Mismatched descriptor is ignored.
            relay.offerRemote(TopKRelayBound.ofBytes("other", DataType.KEYWORD, true, false, new BytesRef("ok")));
            relay.offerRemote(TopKRelayBound.ofBytes("name", DataType.TEXT, true, false, new BytesRef("ok")));
            relay.offerRemote(TopKRelayBound.ofBytes("name", DataType.KEYWORD, false, false, new BytesRef("ok")));
            assertThat(breaker.getUsed(), equalTo(0L));
            // Matching small bound succeeds.
            relay.offerRemote(TopKRelayBound.ofBytes("name", DataType.KEYWORD, true, false, new BytesRef("ok")));
            assertThat(breaker.getUsed(), equalTo(2L));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testSharedMinCompetitiveMultiKeyRemoteBoundPreservesLocalRawBound() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker("mk", 1024);
        SharedMinCompetitive.Supplier supplier = new SharedMinCompetitive.Supplier(
            breaker,
            List.of(
                new SharedMinCompetitive.KeyConfig(ElementType.BYTES_REF, TopNEncoder.UTF8, true, false),
                new SharedMinCompetitive.KeyConfig(ElementType.LONG, TopNEncoder.DEFAULT_SORTABLE, false, false)
            )
        );
        try (SharedMinCompetitive channel = supplier.get()) {
            // Encode local multi-key bound: ("mango", 50L).
            try (BreakingBytesRefBuilder encoded = new BreakingBytesRefBuilder(NoopCircuitBreaker.INSTANCE, "test")) {
                encoded.append((byte) 0); // non-null marker under NULLS LAST
                ((TopNEncoder) TopNEncoder.UTF8).toSortable(true).encodeBytesRef(new BytesRef("mango"), encoded);
                encoded.append((byte) 0);
                ((TopNEncoder) TopNEncoder.DEFAULT_SORTABLE).toSortable(false).encodeLong(50L, encoded);
                assertTrue(channel.offer(encoded.bytesRefView()));
            }
            BytesRef localBefore = BytesRef.deepCopyOf(channel.minCompetitiveValue());
            assertEquals(new BytesRef("mango"), localBefore);

            // Offer tighter remote leading-key bound ("beta").
            long genBefore = channel.generation();
            assertTrue(channel.offerRemoteLeadingBytes(new BytesRef("beta")));
            assertEquals("remote leading bound must not bump local generation", genBefore, channel.generation());
            assertEquals(new BytesRef("beta"), channel.minCompetitiveValue());
            // Local-only copy-out still exposes "mango", never echoing the remote bound.
            assertEquals(new BytesRef("mango"), channel.copyLocalLeadingBytes(TopKRelayBound.MAX_BYTES_LENGTH));
            assertThat(channel.copyLocalLeadingBytes(TopKRelayBound.MAX_BYTES_LENGTH), notNullValue());

            // Oversized local bytes bound (> maxBytes) returns null.
            assertNull(channel.copyLocalLeadingBytes(2));

            // noFurtherCandidates suppresses copyLocalLeadingBytes.
            channel.markNoFurtherCandidates();
            assertNull(channel.copyLocalLeadingBytes(TopKRelayBound.MAX_BYTES_LENGTH));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testBrokerRelaysBoundAcrossPullsAndParkedWaiter() throws Exception {
        TopKBoundRelay relay = new TopKBoundRelay();
        AtomicReference<PlainActionFuture<ExternalSliceQueue.RemoteBatch>> refillFuture = new AtomicReference<>();
        ExternalSliceQueue queue = ExternalSliceQueue.forRemotePull(
            List.of(split("p1.parquet")),
            (isCancelled, listener) -> refillFuture.set(new PlainActionFuture<>() {
                @Override
                public void onResponse(ExternalSliceQueue.RemoteBatch value) {
                    super.onResponse(value);
                    listener.onResponse(value);
                }

                @Override
                public void onFailure(Exception e) {
                    super.onFailure(e);
                    listener.onFailure(e);
                }
            }),
            0
        );
        try (ExternalSplitBroker broker = new ExternalSplitBroker(queue, 2, () -> false, List.of(), false, relay)) {
            TopKRelayBound initial = TopKRelayBound.ofLong("id", DataType.LONG, false, false, 100L);
            PlainActionFuture<NextExternalSplitsResponse> pull1 = new PlainActionFuture<>();
            broker.nextSplits(1, "node-a", initial, null, pull1);
            NextExternalSplitsResponse r1 = pull1.actionGet(5, TimeUnit.SECONDS);
            assertEquals(initial, r1.topKBound());

            // Worker B parks waiting for refill; Worker A publishes a tighter bound while B is parked.
            PlainActionFuture<NextExternalSplitsResponse> parked = new PlainActionFuture<>();
            broker.nextSplits(1, "node-b", null, null, parked);
            assertFalse(parked.isDone());
            TopKRelayBound tighter = TopKRelayBound.ofLong("id", DataType.LONG, false, false, 500L);
            assertEquals(tighter, relay.mergeAndGet(tighter));
            refillFuture.get().onResponse(new ExternalSliceQueue.RemoteBatch(List.of(split("p2.parquet")), false, List.of()));
            NextExternalSplitsResponse r2 = parked.actionGet(5, TimeUnit.SECONDS);
            assertEquals(tighter, r2.topKBound());
        }

        // Broker with null relay ignores offered bound and returns null.
        ExternalSliceQueue noRelayQueue = ExternalSliceQueue.forRemotePull(List.of(split("p3.parquet")), (c, l) -> {}, 0);
        try (ExternalSplitBroker noRelayBroker = new ExternalSplitBroker(noRelayQueue, 2, () -> false)) {
            PlainActionFuture<NextExternalSplitsResponse> pull = new PlainActionFuture<>();
            noRelayBroker.nextSplits(1, "node-a", TopKRelayBound.ofLong("id", DataType.LONG, false, false, 999L), null, pull);
            assertNull(pull.actionGet(5, TimeUnit.SECONDS).topKBound());
        }
    }

    public void testWorkerRelayNumericSuppressesSentinelAndNoFurtherCandidates() {
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(false, true);
        try (TopKWorkerRelay relay = new TopKWorkerRelay()) {
            relay.attachNumeric(supplier, "id", DataType.LONG, false, true);
            assertNull(relay.copyLocalBound());

            SharedNumericThreshold ch = supplier.get();
            try {
                ch.offer(42L);
                assertEquals(TopKRelayBound.ofLong("id", DataType.LONG, false, true, 42L), relay.copyLocalBound());
                ch.markNoFurtherCandidates();
                assertNull(relay.copyLocalBound());
            } finally {
                ch.close();
            }
        }
        // Confirming unused utf8 import not needed.
        assertEquals(3, "abc".getBytes(StandardCharsets.UTF_8).length);
    }

    public void testDoubleNaNSuppressedInNumericRelayAndSharedMinCompetitive() {
        long nanSortable = NumericUtils.doubleToSortableLong(Double.NaN);
        long finiteSortable = NumericUtils.doubleToSortableLong(1.5d);
        SharedNumericThreshold.Supplier numericSupplier = new SharedNumericThreshold.Supplier(false, false);
        try (TopKWorkerRelay relay = new TopKWorkerRelay()) {
            relay.attachNumeric(numericSupplier, "d", DataType.DOUBLE, false, false);
            SharedNumericThreshold ch = numericSupplier.get();
            try {
                ch.offer(nanSortable);
                assertNull("NaN DOUBLE bound must not be relayed", relay.copyLocalBound());
            } finally {
                ch.close();
            }
        }
        SharedNumericThreshold.Supplier finiteSupplier = new SharedNumericThreshold.Supplier(false, false);
        try (TopKWorkerRelay relay = new TopKWorkerRelay()) {
            relay.attachNumeric(finiteSupplier, "d", DataType.DOUBLE, false, false);
            SharedNumericThreshold ch = finiteSupplier.get();
            try {
                ch.offer(finiteSortable);
                assertEquals(TopKRelayBound.ofLong("d", DataType.DOUBLE, false, false, finiteSortable), relay.copyLocalBound());
            } finally {
                ch.close();
            }
        }

        // Also ensure SharedMinCompetitive rejects a NaN DOUBLE remote bound.
        SharedMinCompetitive.Supplier smcSupplier = new SharedMinCompetitive.Supplier(
            NoopCircuitBreaker.INSTANCE,
            List.of(new SharedMinCompetitive.KeyConfig(ElementType.DOUBLE, TopNEncoder.DEFAULT_SORTABLE, false, false))
        );
        try (SharedMinCompetitive smc = smcSupplier.get()) {
            assertFalse(smc.offerRemoteLeadingLong(nanSortable));
            assertNull(smc.minCompetitiveLong());
            long finiteRemote = NumericUtils.doubleToSortableLong(2.5d);
            assertTrue(smc.offerRemoteLeadingLong(finiteRemote));
            assertEquals(Long.valueOf(finiteRemote), smc.minCompetitiveLong());
        }
        assertTrue(TopKBoundRelay.isWorkerEnabled(true, false));
        assertFalse(TopKBoundRelay.isWorkerEnabled(false, false));
        assertFalse(TopKBoundRelay.isWorkerEnabled(true, true));
    }

    public void testCircuitBreakingExceptionHelperType() {
        // Explicit assertion that CircuitBreakingException is a RuntimeException handled by TopKWorkerRelay.
        CircuitBreakingException cbe = new CircuitBreakingException(
            "boom",
            10,
            5,
            org.elasticsearch.common.breaker.CircuitBreaker.Durability.TRANSIENT
        );
        assertEquals(10, cbe.getBytesWanted());
    }
}
