/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.enrich;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.test.RandomBlock;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.junit.After;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class LookupFromIndexServiceResponseTests extends AbstractWireSerializingTestCase<LookupFromIndexService.LookupResponse> {
    private final List<CircuitBreaker> breakers = new ArrayList<>();

    LookupFromIndexService.LookupResponse createTestInstance(BlockFactory blockFactory) {
        String planString = randomBoolean() ? randomAlphaOfLength(20) : null;
        return new LookupFromIndexService.LookupResponse(
            randomList(0, 10, () -> randomPage(blockFactory)),
            blockFactory,
            planString,
            0L,
            randomNonNegativeLong(),
            randomList(0, 3, () -> randomAlphaOfLength(10))
        );
    }

    /**
     * Build a random {@link Page} to test serialization.
     */
    Page randomPage(BlockFactory blockFactory) {
        Block[] blocks = new Block[between(1, 20)];
        int positionCount = between(1, 100);
        try {
            for (int i = 0; i < blocks.length; i++) {
                blocks[i] = RandomBlock.randomBlock(
                    blockFactory,
                    RandomBlock.randomElementType(),
                    positionCount,
                    randomBoolean(),
                    1,
                    1,
                    0,
                    0
                ).block();
            }
        } finally {
            if (blocks[blocks.length - 1] == null) {
                Releasables.close(blocks);
            }
        }
        return new Page(blocks);
    }

    @Override
    protected LookupFromIndexService.LookupResponse createTestInstance() {
        // Can't use a real block factory for the basic serialization tests because they don't release.
        return createTestInstance(TestBlockFactory.getNonBreakingInstance());
    }

    @Override
    protected Writeable.Reader<LookupFromIndexService.LookupResponse> instanceReader() {
        return in -> new LookupFromIndexService.LookupResponse(
            in,
            TestBlockFactory.getNonBreakingInstance(),
            new ThreadContext(Settings.EMPTY)
        );
    }

    @Override
    protected LookupFromIndexService.LookupResponse mutateInstance(LookupFromIndexService.LookupResponse instance) throws IOException {
        assertThat(instance.blockFactory, sameInstance(TestBlockFactory.getNonBreakingInstance()));
        List<Page> pages = new ArrayList<>(instance.pages().size());
        pages.addAll(instance.pages());
        String planString = instance.planString();
        if (randomBoolean()) {
            // Mutate pages
            pages.add(randomPage(TestBlockFactory.getNonBreakingInstance()));
        } else {
            // Mutate planString
            planString = planString == null ? randomAlphaOfLength(20) : planString + "_mutated";
        }
        return new LookupFromIndexService.LookupResponse(
            pages,
            instance.blockFactory,
            planString,
            instance.bytesRead() + 1L,
            instance.cpuNanos(),
            instance.warnings()
        );
    }

    public void testWithBreaker() throws IOException {
        BlockFactory origFactory = blockFactory();
        BlockFactory copyFactory = blockFactory();
        LookupFromIndexService.LookupResponse orig = createTestInstance(origFactory);
        try {
            LookupFromIndexService.LookupResponse copy = copyInstance(
                orig,
                getNamedWriteableRegistry(),
                (out, v) -> v.writeTo(out),
                in -> new LookupFromIndexService.LookupResponse(in, copyFactory, new ThreadContext(Settings.EMPTY)),
                TransportVersion.current()
            );
            try {
                assertThat(copy, equalTo(orig));
            } finally {
                copy.decRef();
            }
            assertThat(copyFactory.breaker().getUsed(), equalTo(0L));
        } finally {
            orig.decRef();
        }
        assertThat(origFactory.breaker().getUsed(), equalTo(0L));
    }

    /**
     * Tests that the planString field is properly serialized and deserialized.
     */
    public void testPlanStringSerialization() throws IOException {
        BlockFactory origFactory = blockFactory();
        BlockFactory copyFactory = blockFactory();

        // Test with planString
        LookupFromIndexService.LookupResponse origWithPlan = new LookupFromIndexService.LookupResponse(
            randomList(0, 5, () -> randomPage(origFactory)),
            origFactory,
            "test-plan-string",
            0L,
            0L,
            List.of()
        );
        try {
            LookupFromIndexService.LookupResponse copyWithPlan = copyInstance(
                origWithPlan,
                getNamedWriteableRegistry(),
                (out, v) -> v.writeTo(out),
                in -> new LookupFromIndexService.LookupResponse(in, copyFactory, new ThreadContext(Settings.EMPTY)),
                TransportVersion.current()
            );
            try {
                assertThat(copyWithPlan.planString(), equalTo("test-plan-string"));
                assertThat(copyWithPlan, equalTo(origWithPlan));
            } finally {
                copyWithPlan.decRef();
            }
        } finally {
            origWithPlan.decRef();
        }

        // Test without planString
        LookupFromIndexService.LookupResponse origWithoutPlan = new LookupFromIndexService.LookupResponse(
            randomList(0, 5, () -> randomPage(origFactory)),
            origFactory,
            null,
            0L,
            0L,
            List.of()
        );
        try {
            LookupFromIndexService.LookupResponse copyWithoutPlan = copyInstance(
                origWithoutPlan,
                getNamedWriteableRegistry(),
                (out, v) -> v.writeTo(out),
                in -> new LookupFromIndexService.LookupResponse(in, copyFactory, new ThreadContext(Settings.EMPTY)),
                TransportVersion.current()
            );
            try {
                assertThat(copyWithoutPlan.planString(), nullValue());
                assertThat(copyWithoutPlan, equalTo(origWithoutPlan));
            } finally {
                copyWithoutPlan.decRef();
            }
        } finally {
            origWithoutPlan.decRef();
        }
    }

    /**
     * The CPU time of the lookup driver travels with the response, and a node that predates it reads 0.
     */
    public void testCpuNanosSerialization() throws IOException {
        BlockFactory senderFactory = blockFactory();
        BlockFactory receiverFactory = blockFactory();
        long cpuNanos = randomLongBetween(1, Long.MAX_VALUE);
        LookupFromIndexService.LookupResponse original = new LookupFromIndexService.LookupResponse(
            List.of(randomPage(senderFactory)),
            senderFactory,
            null,
            0L,
            cpuNanos,
            List.of()
        );
        try {
            LookupFromIndexService.LookupResponse current = copyInstance(
                original,
                getNamedWriteableRegistry(),
                (out, v) -> v.writeTo(out),
                in -> new LookupFromIndexService.LookupResponse(in, receiverFactory, new ThreadContext(Settings.EMPTY)),
                TransportVersion.current()
            );
            try {
                assertThat(current.cpuNanos(), equalTo(cpuNanos));
            } finally {
                current.decRef();
            }
            LookupFromIndexService.LookupResponse old = copyInstance(
                original,
                getNamedWriteableRegistry(),
                (out, v) -> v.writeTo(out),
                in -> new LookupFromIndexService.LookupResponse(in, receiverFactory, new ThreadContext(Settings.EMPTY)),
                TransportVersionUtils.getPreviousVersion(DriverCompletionInfo.ESQL_LOOKUP_CPU_NANOS)
            );
            try {
                assertThat(old.cpuNanos(), equalTo(0L));
            } finally {
                old.decRef();
            }
        } finally {
            original.decRef();
        }
    }

    /**
     * Tests that we don't reserve any memory other than that in the {@link Page}s we
     * hold, and calling {@link LookupFromIndexService.LookupResponse#takePages}
     * gives us those pages. If we then close those pages, we should have 0
     * reserved memory.
     */
    public void testTakePages() {
        BlockFactory factory = blockFactory();
        LookupFromIndexService.LookupResponse orig = createTestInstance(factory);
        try {
            if (orig.pages().isEmpty()) {
                assertThat(factory.breaker().getUsed(), equalTo(0L));
                return;
            }
            List<Page> pages = orig.takePages();
            Releasables.closeExpectNoException(Releasables.wrap(Iterators.map(pages.iterator(), page -> page::releaseBlocks)));
            assertThat(factory.breaker().getUsed(), equalTo(0L));
            assertThat(orig.takePages(), nullValue());
        } finally {
            orig.decRef();
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testSenderWriteToReleasesAfterBreakerTrip() throws IOException {
        BlockFactory pageFactory = blockFactory();
        BlockFactory writeToFactory = blockFactory(ByteSizeValue.ZERO);
        List<Page> pages = randomList(2, 5, () -> randomPage(pageFactory));
        LookupFromIndexService.LookupResponse response = new LookupFromIndexService.LookupResponse(
            pages,
            writeToFactory,
            null,
            0L,
            0L,
            List.of()
        );
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            expectThrows(CircuitBreakingException.class, () -> response.writeTo(out));
        } finally {
            response.decRef();
        }
    }

    public void testReceiverReleasesAlreadyReadPagesOnBreakerTrip() throws IOException {
        int pageCount = between(10, 20);
        BlockFactory senderFactory = blockFactory();
        List<Page> originalPages = randomList(pageCount, pageCount, () -> nonNullRandomPage(senderFactory));
        long pagesHeapBytes = originalPages.stream().mapToLong(Page::ramBytesUsedByBlocks).sum();
        LookupFromIndexService.LookupResponse sender = new LookupFromIndexService.LookupResponse(
            originalPages,
            senderFactory,
            randomBoolean() ? randomAlphaOfLength(20) : null,
            0L,
            0L,
            List.of()
        );
        BytesReference wireBytes;
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(TransportVersion.current());
            sender.writeTo(out);
            wireBytes = out.bytes();
        } finally {
            sender.decRef();
        }

        BlockFactory receiverFactory = blockFactory(ByteSizeValue.ofBytes(pagesHeapBytes / 4));
        try (StreamInput in = new NamedWriteableAwareStreamInput(wireBytes.streamInput(), new NamedWriteableRegistry(List.of()))) {
            in.setTransportVersion(TransportVersion.current());
            expectThrows(
                CircuitBreakingException.class,
                () -> new LookupFromIndexService.LookupResponse(in, receiverFactory, new ThreadContext(Settings.EMPTY))
            );
        }
    }

    private Page nonNullRandomPage(BlockFactory blockFactory) {
        Block[] blocks = new Block[between(1, 20)];
        int positionCount = between(1, 100);
        try {
            for (int i = 0; i < blocks.length; i++) {
                var randomBlock = RandomBlock.randomBlock(blockFactory, RandomBlock.randomElementType(), positionCount, false, 1, 1, 0, 0);
                blocks[i] = randomBlock.block();
            }
        } finally {
            if (blocks[blocks.length - 1] == null) {
                Releasables.close(blocks);
            }
        }
        return new Page(blocks);
    }

    public void testReceiverReleasesPagesOnTrailingReadFailure() throws IOException {
        BlockFactory senderFactory = blockFactory();
        int pageCount = between(1, 4);
        LookupFromIndexService.LookupResponse sender = new LookupFromIndexService.LookupResponse(
            randomList(pageCount, pageCount, () -> randomPage(senderFactory)),
            senderFactory,
            randomAlphaOfLength(20), // ensure non-null planString so trailing bytes exist to truncate
            0L,
            0L,
            List.of()
        );
        BytesReference wireBytes;
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(TransportVersion.current());
            sender.writeTo(out);
            wireBytes = out.bytes();
        } finally {
            sender.decRef();
        }

        BytesReference truncated = wireBytes.slice(0, wireBytes.length() - 1);
        try (StreamInput in = new NamedWriteableAwareStreamInput(truncated.streamInput(), new NamedWriteableRegistry(List.of()))) {
            in.setTransportVersion(TransportVersion.current());
            expectThrows(
                EOFException.class,
                () -> new LookupFromIndexService.LookupResponse(in, blockFactory(), new ThreadContext(Settings.EMPTY))
            );
        }
    }

    /**
     * The BWC branch in the LookupResponse constructor reads warnings from the thread context
     * when deserializing from an old node. It must <em>take</em> them (removing them) rather
     * than just reading, otherwise they also travel as response headers and get duplicated.
     * We verify by deserializing twice on the same thread context — the second read should
     * get no warnings.
     */
    public void testBwcReadTakesWarningsFromThreadContext() throws IOException {
        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(DriverCompletionInfo.ESQL_DRIVER_WARNINGS);
        BlockFactory senderFactory = blockFactory();
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);

        // Serialize at the old version — warnings won't be on the wire
        LookupFromIndexService.LookupResponse original = new LookupFromIndexService.LookupResponse(
            List.of(randomPage(senderFactory)),
            senderFactory,
            null,
            0L,
            0L,
            List.of("some warning", "another warning")
        );
        BytesReference wireBytes;
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(oldVersion);
            original.writeTo(out);
            wireBytes = out.bytes();
        } finally {
            original.decRef();
        }

        // Simulate transport depositing warnings into thread context
        threadContext.addResponseHeader("Warning", HeaderWarning.formatWarning("some warning"));
        threadContext.addResponseHeader("Warning", HeaderWarning.formatWarning("another warning"));

        // First deserialization should eat the warnings from thread context
        BlockFactory firstFactory = blockFactory();
        LookupFromIndexService.LookupResponse first;
        try (StreamInput in = new NamedWriteableAwareStreamInput(wireBytes.streamInput(), new NamedWriteableRegistry(List.of()))) {
            in.setTransportVersion(oldVersion);
            first = new LookupFromIndexService.LookupResponse(in, firstFactory, threadContext);
        }
        try {
            assertThat(first.warnings(), hasSize(2));
            assertThat(first.warnings(), contains("some warning", "another warning"));
        } finally {
            first.decRef();
        }

        // A second deserialization on the same thread context should get no warnings
        BlockFactory secondFactory = blockFactory();
        LookupFromIndexService.LookupResponse second;
        try (StreamInput in = new NamedWriteableAwareStreamInput(wireBytes.streamInput(), new NamedWriteableRegistry(List.of()))) {
            in.setTransportVersion(oldVersion);
            second = new LookupFromIndexService.LookupResponse(in, secondFactory, threadContext);
        }
        try {
            assertThat(
                "first read must eat warnings so a second read on the same thread context does not duplicate them",
                second.warnings(),
                empty()
            );
        } finally {
            second.decRef();
        }
    }

    private BlockFactory blockFactory() {
        return blockFactory(ByteSizeValue.ofMb(4 /* more than we need*/));
    }

    private BlockFactory blockFactory(ByteSizeValue limit) {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, limit).withCircuitBreaking();
        breakers.add(bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST));
        return BlockFactory.builder(bigArrays).build();
    }

    @After
    public void allBreakersEmpty() throws Exception {
        // first check that all big arrays are released, which can affect breakers
        MockBigArrays.ensureAllArraysAreReleased();

        for (CircuitBreaker breaker : breakers) {
            assertThat("Unexpected used in breaker: " + breaker, breaker.getUsed(), equalTo(0L));
        }
    }
}
