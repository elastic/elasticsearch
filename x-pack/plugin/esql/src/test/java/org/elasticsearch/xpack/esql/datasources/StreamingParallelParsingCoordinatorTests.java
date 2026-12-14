/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import com.github.luben.zstd.ZstdOutputStream;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDecompressionCodec;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonFormatReader;
import org.elasticsearch.xpack.esql.datasource.zstd.ZstdDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.cache.CountingInputStream;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStatsCapture;
import org.elasticsearch.xpack.esql.datasources.cache.StatsCapturingIterator;
import org.elasticsearch.xpack.esql.datasources.cache.StripeStatsHarvester;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.CountingMtimeStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget.UntrackedWait;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;
import org.hamcrest.Matchers;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;
import java.util.zip.GZIPOutputStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;

public class StreamingParallelParsingCoordinatorTests extends ESTestCase {

    private static final BlockFactory TEST_BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    public void testBasicStreamingParallelParse() throws Exception {
        int lineCount = 200;
        String content = buildContent(lineCount);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));

        ExecutorService executor = Executors.newFixedThreadPool(6);
        try {
            LineFormatReader reader = new LineFormatReader(1024);
            List<String> allLines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(reader, stream, List.of("line"), 50, 4, executor, ErrorPolicy.STRICT)
            );

            assertEquals(lineCount, allLines.size());
            for (int i = 0; i < lineCount; i++) {
                assertEquals("line-" + String.format(Locale.ROOT, "%04d", i), allLines.get(i));
            }
        } finally {
            executor.shutdownNow();
        }
    }

    public void testStopSupplierStopsFurtherChunkDispatch() throws Exception {
        int lineCount = 500;
        String content = buildContent(lineCount);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));
        AtomicBoolean stop = new AtomicBoolean(false);
        LineFormatReader reader = new LineFormatReader(512);
        ExecutorService executor = Executors.newFixedThreadPool(6);
        try {
            try (
                CloseableIterator<Page> iter = StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    stream,
                    null,
                    List.of("line"),
                    50,
                    4,
                    executor,
                    ErrorPolicy.STRICT,
                    null,
                    0L,
                    SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                    null,
                    -1L,
                    StripeColumnScope.PROJECTED,
                    FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                    StreamingParallelParsingCoordinator.WarningSinks.NONE,
                    StreamingSegmentatorAdmission.unbounded(),
                    NoopCircuitBreaker.INSTANCE,
                    ExternalReadCounters.NOOP,
                    null,
                    stop::get
                )
            ) {
                assertTrue(iter.hasNext());
                Page first = iter.next();
                int rows = first.getPositionCount();
                first.releaseBlocks();
                stop.set(true);
                while (iter.hasNext()) {
                    Page page = iter.next();
                    rows += page.getPositionCount();
                    page.releaseBlocks();
                }
                assertThat(rows, Matchers.greaterThan(0));
                assertThat(rows, Matchers.lessThan(lineCount));
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
        }
    }

    /**
     * The columns read from chunk 0 are handed to every later chunk, so each binds the pinned schema by name. Chunk 0
     * reads its own header and is handed none.
     */
    public void testHeaderColumnsReadFromChunkZeroReachEveryLaterChunk() throws Exception {
        LineFormatReader reader = new LineFormatReader(512);
        reader.headerColumns = List.of("line");

        List<FormatReadContext> contexts = readAllPinned(reader);

        assertThat(contexts.size(), Matchers.greaterThan(1));
        for (FormatReadContext ctx : contexts) {
            assertEquals(ctx.firstSplit() ? null : List.of("line"), ctx.fileHeaderColumns());
        }
    }

    /**
     * An empty answer means chunk 0 held no header line (a comment or skipped run longer than the chunk), which says
     * nothing about the file. It must not be stored: later chunks are then handed no columns and fail loudly, rather
     * than being handed "the file has no columns" and silently reading nothing.
     */
    public void testAnEmptyHeaderFromChunkZeroIsNotHandedToLaterChunks() throws Exception {
        LineFormatReader reader = new LineFormatReader(512);
        reader.headerColumns = List.of();

        List<FormatReadContext> contexts = readAllPinned(reader);

        assertThat(contexts.size(), Matchers.greaterThan(1));
        for (FormatReadContext ctx : contexts) {
            assertNull(ctx.fileHeaderColumns());
        }
    }

    public void testTheConfiguredExtremumWidthReachesEveryChunkContext() throws Exception {
        int narrow = 64;
        LineFormatReader reader = new LineFormatReader(512);

        List<FormatReadContext> contexts = readAllPinned(reader, narrow, 4);

        assertThat(contexts.size(), Matchers.greaterThan(1));
        for (FormatReadContext ctx : contexts) {
            assertEquals("every chunk reads at the configured width", narrow, ctx.statsMaxExtremumBytes());
        }

        List<FormatReadContext> single = readAllPinned(new LineFormatReader(512), narrow, 1);
        assertEquals("the single-pass fallback reads once", 1, single.size());
        assertEquals(narrow, single.get(0).statsMaxExtremumBytes());
    }

    private static List<FormatReadContext> readAllPinned(LineFormatReader reader) throws Exception {
        return readAllPinned(reader, null, FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES, 4);
    }

    /** As above, over a given file, so a header read that fails names a location in the log. */
    private static List<FormatReadContext> readAllPinned(LineFormatReader reader, @Nullable StorageObject file) throws Exception {
        return readAllPinned(reader, file, FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES, 4);
    }

    private static List<FormatReadContext> readAllPinned(LineFormatReader reader, int maxExtremumBytes, int parallelism) throws Exception {
        return readAllPinned(reader, null, maxExtremumBytes, parallelism);
    }

    private static List<FormatReadContext> readAllPinned(
        LineFormatReader reader,
        @Nullable StorageObject file,
        int maxExtremumBytes,
        int parallelism
    ) throws Exception {
        InputStream stream = new ByteArrayInputStream(buildContent(500).getBytes(StandardCharsets.UTF_8));
        List<DatasetField> pinned = List.of(datasetColumn("line", DataType.KEYWORD, true));
        ExecutorService executor = Executors.newFixedThreadPool(6);
        try (
            CloseableIterator<Page> iter = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                stream,
                file,
                List.of("line"),
                50,
                parallelism,
                executor,
                ErrorPolicy.STRICT,
                pinned,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                maxExtremumBytes,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                new NoopCircuitBreaker("test"),
                ExternalReadCounters.NOOP,
                null,
                null
            )
        ) {
            while (iter.hasNext()) {
                iter.next().releaseBlocks();
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
        }
        synchronized (reader.seenContexts) {
            return new ArrayList<>(reader.seenContexts);
        }
    }

    public void testSingleLineFallback() throws Exception {
        String content = "line-0000\n";
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(1024);
            List<String> allLines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(reader, stream, List.of("line"), 50, 1, executor, ErrorPolicy.STRICT)
            );

            assertEquals(1, allLines.size());
            assertEquals("line-0000", allLines.get(0));
        } finally {
            executor.shutdownNow();
        }
    }

    public void testEmptyStream() throws Exception {
        InputStream stream = new ByteArrayInputStream(new byte[0]);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(1024);
            List<String> allLines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(reader, stream, List.of("line"), 50, 4, executor, ErrorPolicy.STRICT)
            );

            assertEquals(0, allLines.size());
        } finally {
            executor.shutdownNow();
        }
    }

    public void testLargeContentPreservesOrder() throws Exception {
        int lineCount = 5000;
        String content = buildContent(lineCount);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));

        ExecutorService executor = Executors.newFixedThreadPool(10);
        try {
            LineFormatReader reader = new LineFormatReader(4096);
            List<String> allLines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(reader, stream, List.of("line"), 100, 8, executor, ErrorPolicy.STRICT)
            );

            assertEquals(lineCount, allLines.size());
            for (int i = 0; i < lineCount; i++) {
                assertEquals("line-" + String.format(Locale.ROOT, "%04d", i), allLines.get(i));
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Mirror of {@code ParallelParsingCoordinatorTests#testParallelReadPropagatesPerSegmentPartialsToSink}
     * for the streaming coordinator: the per-chunk parser tasks run on worker threads, so without an
     * explicit sink parameter the reader's close hook publishes into a {@link ThreadLocal} that's
     * never bound there and every per-chunk contribution is dropped. The 9-arg {@code parallelRead}
     * overload threads a consumer-owned sink; this test asserts the worker bind actually wires the
     * publish into it.
     */
    public void testParallelReadPropagatesPerChunkPartialsToSink() throws Exception {
        // Content needs to span > 2 chunk-buffers so the segmentator dispatches more than one chunk;
        // chunkSize == reader.minimumSegmentSize() (= 512 here), so ~5000 bytes gives ~10 chunks.
        int lineCount = 500;
        String content = buildContent(lineCount);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));
        String path = "mem://streaming-capture-test";
        StatsPublishingLineReader reader = new StatsPublishingLineReader(512, path);

        ConcurrentMap<String, List<Map<String, Object>>> sink = ExternalStatsCapture.newSink();
        ExecutorService executor = Executors.newFixedThreadPool(6);
        try {
            CloseableIterator<Page> outer = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                stream,
                null,
                List.of("line"),
                50,
                4,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                sink,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            );
            try (CloseableIterator<Page> iter = StatsCapturingIterator.wrap(outer, sink)) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        } finally {
            executor.shutdownNow();
        }

        List<Map<String, Object>> contributions = sink.getOrDefault(path, List.of());
        long partialCount = contributions.stream().filter(m -> Boolean.TRUE.equals(m.get(ExternalStats.PARTIAL_CHUNK_KEY))).count();
        assertThat(
            "Streaming parallel parsing must propagate per-chunk partials to the bound sink. Saw "
                + contributions.size()
                + " total contributions, "
                + partialCount
                + " partials. Contributions: "
                + contributions,
            partialCount,
            Matchers.greaterThanOrEqualTo(2L)
        );
    }

    /**
     * The streaming path stamps every chunk with the object's last-modified so that chunk's statistics can be
     * cached under a pinned mtime. Nothing but a capture ever reads that stamp, and the probe is a round trip
     * against a store that may carry no last-modified header — so a read with no capture sink must not pay for
     * it.
     *
     * <p>This is the compressed/streaming half of the gate the two row readers apply, and unlike theirs it
     * repeats per chunk rather than once per file, which is why it is worth pinning separately.
     */
    public void testNoCaptureSinkDoesNotProbeTheChunkMtime() throws Exception {
        AtomicInteger uncaptured = new AtomicInteger();
        streamingReadCountingMtimeProbes(null, uncaptured);
        assertEquals("a read with no capture sink must not probe lastModified()", 0, uncaptured.get());

        // Control: the same read WITH a sink must probe, or this would also pass against a path that had
        // stopped stamping chunks altogether. EXACTLY one, because the probe is memoized per file: more than
        // one would mean the memo broke and every chunk is paying a metadata request again.
        AtomicInteger captured = new AtomicInteger();
        List<Instant> capturedStamps = streamingReadCountingMtimeProbes(ExternalStatsCapture.newSink(), captured);
        assertThat("a capturing read probes once for the whole file", captured.get(), Matchers.equalTo(1));

        // The count cannot tell the memo working from the chunks never asking, though: schema inference calls
        // chunkStorageObject() before any parser runs, so one probe satisfies it either way. The stamps pin
        // the other half -- that several chunks got one, and that it is the instant the probe returned.
        assertThat(
            "several chunks must be stamped, or the count above is satisfied by inference alone",
            capturedStamps.size(),
            Matchers.greaterThanOrEqualTo(2)
        );
        assertThat(
            "every chunk of one file carries the probed instant",
            capturedStamps,
            Matchers.everyItem(Matchers.equalTo(MTIME_PROBE_INSTANT))
        );

        // The control above always gets an answer, so on its own it also passes against a memo that caches
        // only successful lookups -- which would still pay a metadata request per chunk on exactly the stores
        // the probe is dear on. These two pin the other outcomes: no last-modified header, and a probe that
        // fails outright.
        AtomicInteger noMtime = new AtomicInteger();
        streamingReadCountingMtimeProbes(ExternalStatsCapture.newSink(), noMtime, new TestFileStorageObject(MTIME_PROBE_PATH, null));
        assertThat("a source with no last-modified is probed once, not per chunk", noMtime.get(), Matchers.equalTo(1));

        AtomicInteger failedProbe = new AtomicInteger();
        streamingReadCountingMtimeProbes(ExternalStatsCapture.newSink(), failedProbe, new FailingMtimeStorageObject(MTIME_PROBE_PATH));
        assertThat("a failed probe is memoized too, not retried per chunk", failedProbe.get(), Matchers.equalTo(1));
    }

    /**
     * The give-up line names the object, and an {@code https} dataset's resource is the user's own URL: a
     * pre-signed one carries its signature in the query string, so the location the log names IS the
     * credential. {@code ExternalFailuresTests} pins the redaction itself; this pins that this call site
     * applies it, which no test of {@code redactHttpUrl} can.
     *
     * <p>Redacting the argument is half of it: a store's own exception can quote the signed URL back, so an
     * attached throwable would carry past the redaction. The double's message is its own path for that
     * reason, and the expectation matches only an event with no throwable on it.
     */
    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator:DEBUG",
        reason = "the give-up is a debug line, and this asserts neither its location nor a throwable carries the signature"
    )
    public void testAFailedMtimeProbeDoesNotLogAPreSignedUrlsSignature() throws Exception {
        String signature = "X-Amz-Signature=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
        String path = "https://bucket.s3.example.com/data/employees.csv?" + signature;
        try (MockLog mockLog = MockLog.capture(StreamingParallelParsingCoordinator.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the give-up line, naming the location without its query string",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.DEBUG,
                    "*no last-modified for [https://bucket.s3.example.com/data/employees.csv];*"
                ) {
                    @Override
                    public boolean innerMatch(LogEvent event) {
                        return event.getThrown() == null; // the store's own message is not ours to redact
                    }
                }
            );
            // Paired with the expectation above, so this cannot pass by the line never being logged at all.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no signature on any debug line",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.DEBUG,
                    "*" + signature + "*"
                )
            );
            streamingReadCountingMtimeProbes(ExternalStatsCapture.newSink(), new AtomicInteger(), new FailingMtimeStorageObject(path));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /**
     * A pre-signed URL carries its signature in its query string, so the location this warning names must not be
     * the full one. The expectation reads the formatted message; the throwable it attaches is the store's own.
     */
    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator:WARN",
        reason = "the close give-up is a warning, and this asserts its location carries no signature"
    )
    public void testAFailedCloseDoesNotLogAPreSignedUrlsSignature() throws Exception {
        String signature = "X-Amz-Signature=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
        String path = "https://bucket.s3.example.com/data/employees.csv?" + signature;
        try (MockLog mockLog = MockLog.capture(StreamingParallelParsingCoordinator.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the close warning, naming the location without its query string",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*Failed to close storage object for [https://bucket.s3.example.com/data/employees.csv]*"
                )
            );
            // Paired with the expectation above, so this cannot pass by the warning never being logged at all.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no signature on any warning",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*" + signature + "*"
                )
            );
            streamingReadCountingMtimeProbes(ExternalStatsCapture.newSink(), new AtomicInteger(), new FailingCloseStorageObject(path));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /**
     * A pre-signed URL carries its signature in its query string, so the location this warning names must not be
     * the full one. The release runs on every read and swallows the stream's failure, so this fires on a complete
     * read rather than needing the early-close shape.
     */
    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator:WARN",
        reason = "the release give-up is a warning, and this asserts its location carries no signature"
    )
    public void testAFailedStreamReleaseDoesNotLogAPreSignedUrlsSignature() throws Exception {
        String signature = "X-Amz-Signature=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
        String path = "https://bucket.s3.example.com/data/employees.csv?" + signature;
        try (MockLog mockLog = MockLog.capture(StreamingParallelParsingCoordinator.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the release warning, naming the location without its query string",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*Failed to release stream for [https://bucket.s3.example.com/data/employees.csv]*"
                )
            );
            // Paired with the expectation above, so this cannot pass by the warning never being logged at all.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no signature on any warning",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*" + signature + "*"
                )
            );
            streamingReadCountingMtimeProbes(
                ExternalStatsCapture.newSink(),
                new AtomicInteger(),
                new TestFileStorageObject(path, MTIME_PROBE_INSTANT),
                new FailingCloseStream(new ByteArrayInputStream(buildContent(500).getBytes(StandardCharsets.UTF_8)))
            );
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** A stream whose {@code close()} fails, so the release give-up fires on an otherwise ordinary read. */
    private static final class FailingCloseStream extends FilterInputStream {
        FailingCloseStream(InputStream in) {
            super(in);
        }

        @Override
        public void close() throws IOException {
            // No location in the message: the warning attaches this throwable in full, so a path added here
            // would carry past the redaction.
            throw new IOException("this stream cannot be released");
        }
    }

    /**
     * A pre-signed URL carries its signature in its query string, so the location this warning names must not be
     * the full one. A header read that throws is what fires it, and that needs no stream or abort.
     */
    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator:WARN",
        reason = "the header-read failure is a warning, and this asserts its location carries no signature"
    )
    public void testAFailedHeaderReadDoesNotLogAPreSignedUrlsSignature() throws Exception {
        String signature = "X-Amz-Signature=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
        String path = "https://bucket.s3.example.com/data/employees.csv?" + signature;
        LineFormatReader reader = new LineFormatReader(512);
        reader.headerColumns = List.of("line");
        reader.headerFailure = new IllegalStateException("cannot read the header");
        try (MockLog mockLog = MockLog.capture(StreamingParallelParsingCoordinator.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the header-read warning, naming the location without its query string",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*could not read header columns from the first chunk of [https://bucket.s3.example.com/data/employees.csv]*"
                )
            );
            // Paired with the expectation above, so this cannot pass by the warning never being logged at all.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no signature on any warning",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*" + signature + "*"
                )
            );
            // The reader needs no captured header names to parse later chunks, so the read survives the
            // failure and every chunk is handed a null fileHeaderColumns. Asserting that keeps the warning
            // from being the only thing this test can still see if the failure starts killing the scan.
            List<FormatReadContext> contexts = readAllPinned(reader, new TestFileStorageObject(path, MTIME_PROBE_INSTANT));
            assertThat(contexts.size(), Matchers.greaterThan(1));
            for (FormatReadContext ctx : contexts) {
                assertNull(ctx.fileHeaderColumns());
            }
            mockLog.assertAllExpectationsMatched();
        }
    }

    private static final String MTIME_PROBE_PATH = "mem://streaming-mtime-probe-test";

    private static final Instant MTIME_PROBE_INSTANT = Instant.parse("2020-01-01T00:00:00Z");

    /**
     * Drains a streaming parallel read whose storage object counts every {@code lastModified()} call, and
     * returns the mtime each chunk was stamped with, in the order the reader saw them.
     */
    private static List<Instant> streamingReadCountingMtimeProbes(
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> sink,
        AtomicInteger probes
    ) throws Exception {
        StorageObject source = new TestFileStorageObject(MTIME_PROBE_PATH, MTIME_PROBE_INSTANT);
        return streamingReadCountingMtimeProbes(sink, probes, source);
    }

    /** As above, over a given source, so the probe's non-answering outcomes can be counted too. */
    private static List<Instant> streamingReadCountingMtimeProbes(
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> sink,
        AtomicInteger probes,
        StorageObject source
    ) throws Exception {
        // > 2 chunk-buffers so the segmentator dispatches several chunks and the per-chunk probe repeats.
        return streamingReadCountingMtimeProbes(
            sink,
            probes,
            source,
            new ByteArrayInputStream(buildContent(500).getBytes(StandardCharsets.UTF_8))
        );
    }

    /** As above, over a given stream, so a release that fails can be driven too. */
    private static List<Instant> streamingReadCountingMtimeProbes(
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> sink,
        AtomicInteger probes,
        StorageObject source,
        InputStream stream
    ) throws Exception {
        StorageObject file = new CountingMtimeStorageObject(source, probes);
        List<Instant> chunkMtimes = Collections.synchronizedList(new ArrayList<>());
        StatsPublishingLineReader reader = new StatsPublishingLineReader(512, MTIME_PROBE_PATH, chunkMtimes);

        ExecutorService executor = Executors.newFixedThreadPool(6);
        try {
            CloseableIterator<Page> outer = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                stream,
                file,
                List.of("line"),
                50,
                4,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                sink,
                -1L,
                sink == null ? StripeColumnScope.NONE : StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            );
            try (CloseableIterator<Page> iter = StatsCapturingIterator.wrap(outer, sink)) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        } finally {
            executor.shutdownNow();
        }
        return chunkMtimes;
    }

    /**
     * An early close (the consumer stops before draining the file — e.g. a LIMIT) must poison the
     * file's captured stats. Otherwise a chunk cut off mid-parse would publish a partial row count
     * under its full byte range, which the coordinator's coverage tiling would accept as a complete
     * cover and cache an under-count. The poison marker makes the reconciler discard the file.
     */
    public void testEarlyClosePoisonsCapturedStats() throws Exception {
        // Large content so many chunks are dispatched; consuming a single page then closing leaves
        // the consumer well short of full consumption (currentChunk < chunksDispatched), i.e. not clean.
        int lineCount = 5000;
        String content = buildContent(lineCount);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));
        String path = "mem://streaming-early-close-test";
        Instant mtime = Instant.parse("2020-01-01T00:00:00Z");
        StorageObject file = new TestFileStorageObject(path, mtime);
        StatsPublishingLineReader reader = new StatsPublishingLineReader(512, path);

        ConcurrentMap<String, List<Map<String, Object>>> sink = ExternalStatsCapture.newSink();
        ExecutorService executor = Executors.newFixedThreadPool(6);
        try {
            CloseableIterator<Page> outer = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                stream,
                file,
                List.of("line"),
                50,
                4,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                sink,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            );
            CloseableIterator<Page> iter = StatsCapturingIterator.wrap(outer, sink);
            // Consume one page, then close without draining — an early termination.
            if (iter.hasNext()) {
                iter.next().releaseBlocks();
            }
            iter.close();
        } finally {
            executor.shutdownNow();
        }

        List<Map<String, Object>> contributions = sink.getOrDefault(path, List.of());
        boolean poisoned = contributions.stream().anyMatch(m -> Boolean.TRUE.equals(m.get(ExternalStats.CHUNK_HAD_ERRORS_KEY)));
        assertTrue("an early close must publish a poison marker so the reconciler discards the incomplete cover", poisoned);
    }

    /**
     * A close that stops the segmentator mid-grow must poison the captured stats even when the consumer has
     * drained every dispatched chunk. Here the first record is larger than a chunk, so the segmentator is
     * still growing it when the close begins and nothing has been dispatched yet: the consumer is trivially
     * "caught up" and the close is not an error, so only the missing EOF shows the file was not fully read.
     */
    public void testCloseMidGrowPoisonsCapturedStatsWhenConsumerCaughtUp() throws Exception {
        assertCloseMidGrowPoisonsCapturedStats(false);
    }

    /**
     * Like {@link #testCloseMidGrowPoisonsCapturedStatsWhenConsumerCaughtUp}, but the read after the close ends the
     * record exactly at the grow buffer's size, so the grow finishes without allocating again after the close.
     */
    public void testCloseMidGrowPoisonsCapturedStatsWhenRecordFillsGrowBuffer() throws Exception {
        assertCloseMidGrowPoisonsCapturedStats(true);
    }

    /**
     * With a 512-byte chunk and 256-byte reads, the grow buffer is 1024 bytes and the stream parks before its
     * fourth read. If {@code recordEndsAtGrowBufferFill}, that read ends the first record with a newline.
     */
    private void assertCloseMidGrowPoisonsCapturedStats(boolean recordEndsAtGrowBufferFill) throws Exception {
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        InputStream stream = parkingMidGrowStream(parked, resume, recordEndsAtGrowBufferFill);
        String path = "mem://streaming-close-before-eof-test";
        StorageObject file = new TestFileStorageObject(path, Instant.parse("2020-01-01T00:00:00Z"));
        ConcurrentMap<String, List<Map<String, Object>>> sink = ExternalStatsCapture.newSink();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> outer = StreamingParallelParsingCoordinator.parallelRead(
                new StatsPublishingLineReader(512, path),
                stream,
                file,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                sink,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            );
            CloseableIterator<Page> iter = StatsCapturingIterator.wrap(outer, sink);
            safeAwait(parked);
            // close() waits for the segmentator, so run it on its own thread and resume the stream only once
            // close is polling: the segmentator must observe the close mid-grow, not race ahead of it.
            Thread closer = new Thread(() -> {
                try {
                    iter.close();
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
            closer.start();
            assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, closer.getState()), 10, TimeUnit.SECONDS);
            resume.countDown();
            closer.join(TimeUnit.SECONDS.toMillis(30));
            assertFalse("close() must return once the segmentator exits", closer.isAlive());
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }

        List<Map<String, Object>> contributions = sink.getOrDefault(path, List.of());
        boolean poisoned = contributions.stream().anyMatch(m -> Boolean.TRUE.equals(m.get(ExternalStats.CHUNK_HAD_ERRORS_KEY)));
        assertTrue("a close mid-grow must publish a poison marker even when the consumer is caught up", poisoned);
    }

    /**
     * A close mid-grow is a stop, not a failure: a consumer already parked in {@code hasNext()} when the close
     * lands must see a clean end of iteration, and no error may be recorded for a later {@code tryAdvance()} to
     * surface. This is the LIMIT / cancellation path, where the query already has its rows and must not fail.
     */
    public void testCloseMidGrowStopsParkedConsumerCleanly() throws Exception {
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        InputStream stream = parkingMidGrowStream(parked, resume, randomBoolean());
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(512),
                stream,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT
            );
            safeAwait(parked);
            // Nothing has been dispatched yet, so the consumer parks in hasNext() until the close wakes it.
            PlainActionFuture<Boolean> consumerHasNext = new PlainActionFuture<>();
            Thread consumer = new Thread(() -> ActionListener.completeWith(consumerHasNext, iter::hasNext));
            consumer.start();
            assertBusy(() -> assertEquals(Thread.State.WAITING, consumer.getState()), 10, TimeUnit.SECONDS);

            // close() waits for the segmentator, so run it on its own thread and resume the stream only once
            // close is polling: the segmentator must observe the close mid-grow, not race ahead of it.
            Thread closer = new Thread(() -> {
                try {
                    iter.close();
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
            closer.start();
            assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, closer.getState()), 10, TimeUnit.SECONDS);
            resume.countDown();
            closer.join(TimeUnit.SECONDS.toMillis(30));
            assertFalse("close() must return once the segmentator exits", closer.isAlive());

            assertFalse("a consumer parked across a close mid-grow must see a clean end", safeGet(consumerHasNext));
            consumer.join(TimeUnit.SECONDS.toMillis(30));
            // tryAdvance checks recorded errors before the closed short-circuit, so it throws if the close was
            // stored as a failure.
            assertNull("a close mid-grow must not be recorded as a failure", iter.tryAdvance());
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * {@code close()} must abort the upstream stream before waiting for {@code tasksOutstanding}, so a
     * segmentator parked in {@code stream.read()} unblocks instead of pinning the closer for 60s.
     * An abort-induced {@link IOException} is teardown, not a query failure: {@code tryAdvance} after
     * close must return null.
     */
    public void testCloseAbortsBlockedUpstreamReadWithoutWaiting() throws Exception {
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicInteger closeCalls = new AtomicInteger();
        InputStream stream = new InputStream() {
            @Override
            public int read() {
                throw new AssertionError("segmentator reads in bulk");
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                parked.countDown();
                try {
                    if (resume.await(15, TimeUnit.SECONDS) == false) {
                        throw new IOException("read was not unblocked by close");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted", e);
                }
                throw new IOException("aborted");
            }

            @Override
            public void close() {
                closeCalls.incrementAndGet();
                resume.countDown();
            }
        };
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(512),
                stream,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT
            );
            safeAwait(parked);
            CountDownLatch closed = new CountDownLatch(1);
            AtomicReference<Exception> closeFailure = new AtomicReference<>();
            Thread closer = new Thread(() -> {
                try {
                    iter.close();
                } catch (Exception e) {
                    closeFailure.set(e);
                } finally {
                    closed.countDown();
                }
            });
            closer.start();
            try {
                assertTrue("close() must return promptly after aborting the blocked read", closed.await(5, TimeUnit.SECONDS));
            } finally {
                closer.join(TimeUnit.SECONDS.toMillis(5));
            }
            assertFalse("closer must exit after aborting the stream", closer.isAlive());
            assertNull(closeFailure.get());
            assertThat(closeCalls.get(), Matchers.greaterThanOrEqualTo(1));
            assertNull("abort during close must not be recorded as a failure", iter.tryAdvance());
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * Close while the segmentator is in {@code RetryableStorageObject} throttle backoff, not a raw
     * {@code read()}. Abort-before-wait is not enough: {@code abortStream} must also cut the sleep or
     * the closer still sits until the 30s hop (or the 60s poll). tryAdvance after close is not a failure.
     */
    public void testCloseAbortsRetryBackoffWithoutWaiting() throws Exception {
        RetryPolicy policy = new RetryPolicy(0, 0, 0, 10, 30_000, 30_000, RetryPolicy.NO_BUDGET, null);
        byte[] payload = "x\n".repeat(32).getBytes(StandardCharsets.UTF_8);
        StorageObject inner = new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                return newStream(0, payload.length);
            }

            @Override
            public InputStream newStream(long position, long length) {
                // Always fail the first byte so resume parks in throttle backoff.
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        throw new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "", "", true, 0L);
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        throw new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "", "", true, 0L);
                    }
                };
            }

            @Override
            public long length() {
                return payload.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("mem://retry-backoff-close");
            }
        };
        RetryableStorageObject obj = new RetryableStorageObject(inner, policy);
        List<Thread> poolThreads = new CopyOnWriteArrayList<>();
        ExecutorService executor = Executors.newFixedThreadPool(4, runnable -> {
            Thread thread = new Thread(runnable, "sppc-retry-backoff");
            poolThreads.add(thread);
            return thread;
        });
        try {
            InputStream stream = obj.newStream();
            CloseableIterator<Page> iter = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(512),
                stream,
                obj,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            );
            assertBusy(
                () -> assertTrue(
                    "segmentator must park in retry backoff",
                    poolThreads.stream().anyMatch(t -> t.getState() == Thread.State.TIMED_WAITING)
                )
            );
            CountDownLatch closed = new CountDownLatch(1);
            AtomicReference<Exception> closeFailure = new AtomicReference<>();
            Thread closer = new Thread(() -> {
                try {
                    iter.close();
                } catch (Exception e) {
                    closeFailure.set(e);
                } finally {
                    closed.countDown();
                }
            });
            closer.start();
            try {
                assertTrue("close() must return promptly after aborting retry backoff", closed.await(5, TimeUnit.SECONDS));
            } finally {
                closer.join(TimeUnit.SECONDS.toMillis(5));
            }
            assertFalse("closer must exit after aborting retry backoff", closer.isAlive());
            assertNull(closeFailure.get());
            assertNull("abort during close must not be recorded as a failure", iter.tryAdvance());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Close while a zstd decoder is blocked on its raw GET. Aborting {@code DecompressedStream}
     * from the closer would {@code Inflater}/{@code ZSTD_DStream} close on the wrong thread
     * (use-after-free). Close must abort only the raw transport; the segmentator finally closes
     * the decoder. tryAdvance after close is not a failure.
     */
    public void testCloseDuringZstdDecodeAbortsTransportNotDecoder() throws Exception {
        byte[] original = "x\n".repeat(256).getBytes(StandardCharsets.UTF_8);
        byte[] compressed = zstdBytes(original);
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicInteger rawAborts = new AtomicInteger();
        StorageObject raw = new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                return new FilterInputStream(new ByteArrayInputStream(compressed)) {
                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        parked.countDown();
                        try {
                            if (resume.await(15, TimeUnit.SECONDS) == false) {
                                throw new IOException("raw read was not unblocked by close");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException("interrupted", e);
                        }
                        throw new IOException("aborted");
                    }

                    @Override
                    public void close() throws IOException {
                        resume.countDown();
                        super.close();
                    }
                };
            }

            @Override
            public void abortStream(InputStream stream) throws IOException {
                rawAborts.incrementAndGet();
                stream.close();
            }

            @Override
            public InputStream newStream(long position, long length) {
                return newStream();
            }

            @Override
            public long length() {
                return compressed.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("mem://zstd-close-during-decode");
            }
        };
        ThreadSensitiveZstdCodec codec = new ThreadSensitiveZstdCodec();
        DecompressingStorageObject decompressing = new DecompressingStorageObject(raw, codec);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(512),
                decompressing::newStream,
                decompressing,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                new NoopCircuitBreaker("streaming-parse-test"),
                ExternalReadCounters.NOOP,
                null
            );
            safeAwait(parked);
            Thread closer = Thread.currentThread();
            CountDownLatch closed = new CountDownLatch(1);
            AtomicReference<Exception> closeFailure = new AtomicReference<>();
            Thread closeThread = new Thread(() -> {
                try {
                    iter.close();
                } catch (Exception e) {
                    closeFailure.set(e);
                } finally {
                    closed.countDown();
                }
            }, "zstd-decode-closer");
            closeThread.start();
            try {
                assertTrue("close() must return promptly after aborting the raw GET", closed.await(5, TimeUnit.SECONDS));
            } finally {
                closeThread.join(TimeUnit.SECONDS.toMillis(5));
            }
            assertFalse("closer must exit after aborting the raw GET", closeThread.isAlive());
            assertNull(closeFailure.get());
            assertThat("raw GET must be aborted from close", rawAborts.get(), Matchers.greaterThanOrEqualTo(1));
            assertFalse("decoder must not be closed while the segmentator is in read()", codec.closedWhileRead.get());
            assertNotNull("segmentator finally must close the decoder", codec.decoderCloseThread.get());
            assertNotEquals("decoder must close on the segmentator thread, not the closer", closeThread, codec.decoderCloseThread.get());
            assertNotEquals(closer, codec.decoderCloseThread.get());
            assertNull("abort during zstd decode must not be recorded as a failure", iter.tryAdvance());
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * Same as {@link #testCloseDuringZstdDecodeAbortsTransportNotDecoder} but the iterator has no
     * {@code StorageObject}. Close must still abort the raw GET through the {@code DecompressedStream}
     * wrapper instead of skipping transport abort.
     */
    public void testCloseAbortsRawWhenDecompressedStreamHasNoStorageObject() throws Exception {
        byte[] original = "x\n".repeat(256).getBytes(StandardCharsets.UTF_8);
        byte[] compressed = zstdBytes(original);
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicInteger rawAborts = new AtomicInteger();
        StorageObject raw = new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                return new FilterInputStream(new ByteArrayInputStream(compressed)) {
                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        parked.countDown();
                        try {
                            if (resume.await(15, TimeUnit.SECONDS) == false) {
                                throw new IOException("raw read was not unblocked by close");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException("interrupted", e);
                        }
                        throw new IOException("aborted");
                    }

                    @Override
                    public void close() throws IOException {
                        resume.countDown();
                        super.close();
                    }
                };
            }

            @Override
            public void abortStream(InputStream stream) throws IOException {
                rawAborts.incrementAndGet();
                stream.close();
            }

            @Override
            public InputStream newStream(long position, long length) {
                return newStream();
            }

            @Override
            public long length() {
                return compressed.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("mem://zstd-close-no-storage-object");
            }
        };
        ThreadSensitiveZstdCodec codec = new ThreadSensitiveZstdCodec();
        DecompressingStorageObject decompressing = new DecompressingStorageObject(raw, codec);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(512),
                decompressing::newStream,
                null,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                new NoopCircuitBreaker("streaming-parse-test"),
                ExternalReadCounters.NOOP,
                null
            );
            safeAwait(parked);
            CountDownLatch closed = new CountDownLatch(1);
            AtomicReference<Exception> closeFailure = new AtomicReference<>();
            Thread closeThread = new Thread(() -> {
                try {
                    iter.close();
                } catch (Exception e) {
                    closeFailure.set(e);
                } finally {
                    closed.countDown();
                }
            }, "zstd-no-so-closer");
            closeThread.start();
            try {
                assertTrue("close() must return promptly after aborting the raw GET", closed.await(5, TimeUnit.SECONDS));
            } finally {
                closeThread.join(TimeUnit.SECONDS.toMillis(5));
            }
            assertFalse("closer must exit after aborting the raw GET", closeThread.isAlive());
            assertNull(closeFailure.get());
            assertThat("raw GET must be aborted from close without a StorageObject", rawAborts.get(), Matchers.greaterThanOrEqualTo(1));
            assertFalse("decoder must not be closed while the segmentator is in read()", codec.closedWhileRead.get());
            assertNotNull("segmentator finally must close the decoder", codec.decoderCloseThread.get());
            assertNotEquals(closeThread, codec.decoderCloseThread.get());
            assertNull(iter.tryAdvance());
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * Interrupt the closer while the zstd segmentator is still in {@code read()}. Abort does not
     * wake the GET, so {@code tasksOutstanding} stays above zero; close must skip the decoder backstop.
     */
    public void testCloseBackstopSkipsDecoderIfSegmentatorStillOutstanding() throws Exception {
        byte[] original = "x\n".repeat(256).getBytes(StandardCharsets.UTF_8);
        byte[] compressed = zstdBytes(original);
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicInteger rawAborts = new AtomicInteger();
        StorageObject raw = new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                return new FilterInputStream(new ByteArrayInputStream(compressed)) {
                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        parked.countDown();
                        try {
                            if (resume.await(15, TimeUnit.SECONDS) == false) {
                                throw new IOException("raw read was not unblocked");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException("interrupted", e);
                        }
                        throw new IOException("aborted");
                    }
                };
            }

            @Override
            public void abortStream(InputStream stream) {
                rawAborts.incrementAndGet();
            }

            @Override
            public InputStream newStream(long position, long length) {
                return newStream();
            }

            @Override
            public long length() {
                return compressed.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("mem://zstd-skip-backstop");
            }
        };
        ThreadSensitiveZstdCodec codec = new ThreadSensitiveZstdCodec();
        DecompressingStorageObject decompressing = new DecompressingStorageObject(raw, codec);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(512),
                decompressing::newStream,
                decompressing,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                new NoopCircuitBreaker("streaming-parse-test"),
                ExternalReadCounters.NOOP,
                null
            );
            safeAwait(parked);
            CountDownLatch closed = new CountDownLatch(1);
            AtomicReference<Exception> closeFailure = new AtomicReference<>();
            Thread closeThread = new Thread(() -> {
                try {
                    iter.close();
                } catch (Exception e) {
                    closeFailure.set(e);
                } finally {
                    closed.countDown();
                }
            }, "zstd-skip-backstop-closer");
            closeThread.start();
            assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, closeThread.getState()));
            closeThread.interrupt();
            try {
                assertTrue("interrupted close() must return without waiting out the 60s poll", closed.await(5, TimeUnit.SECONDS));
            } finally {
                closeThread.join(TimeUnit.SECONDS.toMillis(5));
            }
            assertFalse(closeThread.isAlive());
            assertNull(closeFailure.get());
            assertThat(rawAborts.get(), Matchers.greaterThanOrEqualTo(1));
            assertNull("backstop must not close the decoder while the segmentator is in read()", codec.decoderCloseThread.get());
            assertFalse(codec.closedWhileRead.get());
            resume.countDown();
            assertBusy(() -> assertNotNull(codec.decoderCloseThread.get()));
            assertNotEquals(closeThread, codec.decoderCloseThread.get());
            assertNull(iter.tryAdvance());
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * {@code abortStream} throwing a RuntimeException after the streamClosed CAS must not skip
     * drain / breaker refund. ParallelParsingCoordinator already catches Exception around abort.
     * <p>
     * The signed path also pins the abort-transport warning's redaction: that catch is the only caller of
     * {@code abortStream}, so this throw is the one way to reach the line.
     */
    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator:WARN",
        reason = "the abort give-up is a warning, and this asserts its location carries no signature"
    )
    public void testCloseSurvivesAbortStreamRuntimeException() throws Exception {
        String signature = "X-Amz-Signature=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        StorageObject boom = new AbstractTestStorageObject() {
            @Override
            public void abortStream(InputStream stream) throws IOException {
                stream.close();
                throw new IllegalStateException("abort boom");
            }

            @Override
            public InputStream newStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long length() {
                return 1L;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("https://bucket.s3.example.com/data/abort-boom.csv?" + signature);
            }
        };
        InputStream stream = new InputStream() {
            @Override
            public int read() {
                throw new AssertionError("segmentator reads in bulk");
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                parked.countDown();
                try {
                    if (resume.await(15, TimeUnit.SECONDS) == false) {
                        throw new IOException("read was not unblocked by close");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted", e);
                }
                throw new IOException("aborted");
            }

            @Override
            public void close() {
                resume.countDown();
            }
        };
        PeakTrackingBreaker breaker = new PeakTrackingBreaker();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (MockLog mockLog = MockLog.capture(StreamingParallelParsingCoordinator.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the abort warning, naming the location without its query string",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*Failed to abort transport for [https://bucket.s3.example.com/data/abort-boom.csv]*"
                )
            );
            // Paired with the expectation above, so this cannot pass by the warning never being logged at all.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no signature on any warning",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*" + signature + "*"
                )
            );
            CloseableIterator<Page> iter = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(512),
                stream,
                boom,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                breaker,
                ExternalReadCounters.NOOP,
                null
            );
            safeAwait(parked);
            CountDownLatch closed = new CountDownLatch(1);
            AtomicReference<Exception> closeFailure = new AtomicReference<>();
            Thread closer = new Thread(() -> {
                try {
                    iter.close();
                } catch (Exception e) {
                    closeFailure.set(e);
                } finally {
                    closed.countDown();
                }
            });
            closer.start();
            try {
                assertTrue("close() must return even when abortStream throws", closed.await(5, TimeUnit.SECONDS));
            } finally {
                closer.join(TimeUnit.SECONDS.toMillis(5));
            }
            assertFalse(closer.isAlive());
            assertNull("abortStream RuntimeException must not escape close()", closeFailure.get());
            assertNull(iter.tryAdvance());
            assertEquals(0L, breaker.getUsed());
            mockLog.assertAllExpectationsMatched();
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * An abort that surfaces as {@code read() == -1} must not set {@code reachedEof}. Otherwise
     * close() treats a cancelled prefix as a clean full-file scan and caches under-count stats.
     */
    public void testAbortThatLooksLikeEofDoesNotCacheStats() throws Exception {
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        InputStream stream = new InputStream() {
            @Override
            public int read() {
                throw new AssertionError("segmentator reads in bulk");
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                parked.countDown();
                try {
                    if (resume.await(15, TimeUnit.SECONDS) == false) {
                        throw new IOException("read was not unblocked by close");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted", e);
                }
                return -1;
            }

            @Override
            public void close() {
                resume.countDown();
            }
        };
        String path = "mem://eof-like-abort";
        StorageObject file = new TestFileStorageObject(path, Instant.parse("2020-01-01T00:00:00Z"));
        ConcurrentMap<String, List<Map<String, Object>>> sink = ExternalStatsCapture.newSink();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> outer = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(512),
                stream,
                file,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                sink,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            );
            CloseableIterator<Page> iter = StatsCapturingIterator.wrap(outer, sink);
            safeAwait(parked);
            iter.close();
        } finally {
            resume.countDown();
            executor.shutdownNow();
        }
        List<Map<String, Object>> contributions = sink.getOrDefault(path, List.of());
        boolean poisoned = contributions.stream().anyMatch(m -> Boolean.TRUE.equals(m.get(ExternalStats.CHUNK_HAD_ERRORS_KEY)));
        assertTrue("abort-as-EOF during close must poison stats, not cache an empty cover as complete", poisoned);
    }

    /**
     * An endless record that parks once mid-grow. With a 512-byte chunk and 256-byte reads, the stream parks
     * before its fourth read, while the segmentator is growing past the first chunk. If
     * {@code recordEndsAtGrowBufferFill}, that read ends the first record with a newline.
     */
    private static InputStream parkingMidGrowStream(CountDownLatch parked, CountDownLatch resume, boolean recordEndsAtGrowBufferFill) {
        return new InputStream() {
            long delivered = 0;

            @Override
            public int read() {
                throw new AssertionError("segmentator reads in bulk");
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                if (delivered >= 768 && parked.getCount() > 0) {
                    parked.countDown();
                    try {
                        resume.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("interrupted", e);
                    }
                }
                int n = Math.min(len, 256);
                Arrays.fill(b, off, off + n, (byte) 'x');
                if (recordEndsAtGrowBufferFill && delivered == 768) {
                    b[off + n - 1] = '\n';
                }
                delivered += n;
                return n;
            }
        };
    }

    public void testParserErrorPropagates() throws Exception {
        String content = buildContent(100);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            FailingFormatReader reader = new FailingFormatReader(5, 1024);
            RuntimeException ex = expectThrows(
                RuntimeException.class,
                () -> collectLines(
                    StreamingParallelParsingCoordinator.parallelRead(reader, stream, List.of("line"), 50, 4, executor, ErrorPolicy.STRICT)
                )
            );
            assertTrue(
                "Expected injected failure message but got: " + ex.getMessage(),
                ex.getMessage().contains("injected") || (ex.getCause() != null && ex.getCause().getMessage().contains("injected"))
            );
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Pins the typed-failure contract on the streaming coordinator: a raw
     * {@link IOException} thrown by a worker (here, {@code FailingFormatReader.read}) is stored in
     * {@code firstError} and surfaced by {@code checkError()}'s {@code surface()} as a typed
     * {@link ExternalClientException} (HTTP 400) — including the coordinator's "Streaming parallel parsing
     * failed" prefix — rather than a status-neutral {@link RuntimeException} that would later be
     * misclassified as 500. The injected "injected failure" mirrors the path real failures take (e.g. a
     * record exceeding {@code external_max_record_size}).
     */
    public void testParserIoFailureSurfacesAsExternalClientException() throws Exception {
        String content = buildContent(100);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            FailingFormatReader reader = new FailingFormatReader(5, 1024);
            RuntimeException ex = expectThrows(
                RuntimeException.class,
                () -> collectLines(
                    StreamingParallelParsingCoordinator.parallelRead(reader, stream, List.of("line"), 50, 4, executor, ErrorPolicy.STRICT)
                )
            );
            assertThat(
                "stored IOException must surface as a typed ExternalClientException, not a generic RuntimeException",
                ex,
                Matchers.instanceOf(ExternalClientException.class)
            );
            assertEquals(
                "ExternalClientException must classify as HTTP 400 so the read failure stops being labeled as a server fault",
                RestStatus.BAD_REQUEST,
                ExceptionsHelper.status(ex)
            );
            assertNull("the IOException must not be chained to prevent caused_by leaks", ex.getCause());
            assertThat(
                "the coordinator's context prefix must survive in the surfaced message",
                ex.getMessage(),
                Matchers.containsString("Streaming parallel parsing failed")
            );
            assertThat("the injected detail must survive end-to-end", ex.getMessage(), Matchers.containsString("injected"));
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Verifies the Stage-1 contract: the coordinator infers schema exactly once (from the first
     * chunk on the segmentator thread) and every parser-thread {@code read()} dispatches against
     * the schema-bound reader. Without this, each chunk re-inferred the schema from 20K sample
     * lines — for a 100M-row file split into ~24K chunks, that wasted ~33% of total parsing CPU.
     */
    public void testSchemaInferredOnceAndBoundReaderUsedByParsers() throws Exception {
        int lineCount = 5000;
        String content = buildContent(lineCount);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));

        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            // Small chunkSize forces many chunks so per-chunk inference would be obvious.
            LineFormatReader reader = new LineFormatReader(1024);
            List<String> allLines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(reader, stream, List.of("line"), 100, 4, executor, ErrorPolicy.STRICT)
            );

            assertEquals(lineCount, allLines.size());
            assertEquals("metadata() should be called exactly once for the whole stream", 1, reader.metadataCalls.get());
            assertTrue(
                "expected many parser invocations against the bound reader, got " + reader.boundReadCalls.get(),
                reader.boundReadCalls.get() > 1
            );
            assertEquals("no parser invocation should land on the unbound root reader", 0, reader.unboundReadCalls.get());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * The segmentator only dispatches a chunk after locating its trailing {@code \n} (carry-over
     * is shifted into the next chunk), so every chunk handed to a parser ends on a record
     * terminator. The coordinator therefore must mark every chunk {@code lastSplit=true} so the
     * NDJSON reader can skip its byte-by-byte {@code TrimLastPartialLineInputStream} scan; an
     * earlier version only set this on the EOF chunk, leaving every interior chunk paying the
     * tail-scan cost (visible as ~5% CPU in async-profiler runs over gzip-compressed COUNT(*)).
     */
    public void testParseChunkMarksAllChunksAsLastSplit() throws Exception {
        int lineCount = 1000;
        String content = buildContent(lineCount);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));

        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            // Small chunkSize forces several parser-thread invocations so the assertion exercises
            // both interior chunks and the final EOF chunk.
            LineFormatReader reader = new LineFormatReader(1024);
            collectLines(
                StreamingParallelParsingCoordinator.parallelRead(reader, stream, List.of("line"), 100, 4, executor, ErrorPolicy.STRICT)
            );

            List<FormatReadContext> seen;
            synchronized (reader.seenContexts) {
                seen = new ArrayList<>(reader.seenContexts);
            }
            assertTrue("Expected at least 2 chunks, recorded " + seen.size(), seen.size() >= 2);
            // Contexts may not arrive in chunk-index order across parser threads. Count rather
            // than positional-assert: exactly one chunk owns the file's leading bytes (firstSplit),
            // every chunk is record-aligned, and every chunk is marked lastSplit so line-oriented
            // readers can skip the trailing-partial-line scan.
            int firstSplitCount = 0;
            for (int i = 0; i < seen.size(); i++) {
                FormatReadContext ctx = seen.get(i);
                if (ctx.firstSplit()) {
                    firstSplitCount++;
                }
                assertTrue("chunk[" + i + "] must have lastSplit=true (record-boundary aligned)", ctx.lastSplit());
                assertTrue("chunk[" + i + "] must have recordAligned=true (sliced on \\n)", ctx.recordAligned());
            }
            assertEquals("exactly one chunk must own the file's leading bytes", 1, firstSplitCount);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Canonical-stripe attribution is file-global. On a parallel <b>macro-split</b> ({@code baseFileOffset > 0})
     * each chunk's stats base offset must equal its file-global {@code splitStartByte} — the two are the same
     * file-global byte on a record-aligned chunk, and the stripe grid is file-global
     * ({@code ordinal = floor((statsBase + recordOffsetInChunk) / stripeSize)}). An earlier version passed
     * {@code chunk.coverageStart()} (stream-local, 0-based) to {@code .stats(...)} while {@code .splitStartByte()}
     * used {@code baseFileOffset + coverageStart()}, so a parallel macro-split attributed records to stream-local
     * stripes and misaligned siblings on the file-global grid. Red before that fix, green after.
     */
    public void testParallelStripeBaseIsFileGlobalForMacroSplit() throws Exception {
        int lineCount = 1000;
        String content = buildContent(lineCount);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));
        long baseFileOffset = 1_000_000L; // a non-zero macro-split start

        ConcurrentMap<String, List<Map<String, Object>>> sink = ExternalStatsCapture.newSink();
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            // Small chunkSize forces several chunks so interior + EOF chunks are both exercised.
            LineFormatReader reader = new LineFormatReader(1024);
            collectLines(
                StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    stream,
                    null,
                    List.of("line"),
                    100,
                    4,
                    executor,
                    ErrorPolicy.STRICT,
                    null,
                    baseFileOffset,
                    SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                    sink,
                    64L, // stripe addressing active
                    StripeColumnScope.PROJECTED,
                    FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                    StreamingParallelParsingCoordinator.WarningSinks.NONE
                )
            );

            List<FormatReadContext> seen;
            synchronized (reader.seenContexts) {
                seen = new ArrayList<>(reader.seenContexts);
            }
            assertTrue("Expected at least 2 chunks, recorded " + seen.size(), seen.size() >= 2);
            for (int i = 0; i < seen.size(); i++) {
                FormatReadContext ctx = seen.get(i);
                assertEquals(
                    "chunk[" + i + "] stats base must be file-global (== splitStartByte), not stream-local",
                    ctx.splitStartByte(),
                    ctx.statsBaseOffset()
                );
                assertTrue(
                    "chunk["
                        + i
                        + "] stats base ["
                        + ctx.statsBaseOffset()
                        + "] must include the macro-split baseFileOffset ["
                        + baseFileOffset
                        + "]",
                    ctx.statsBaseOffset() >= baseFileOffset
                );
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * The guard on the {@code stripeStaging.flush()} that {@code close()} runs. A read whose byte range both
     * begins and ends inside one stripe's grid cell — a mid-file macro-split over a decompressed stream, which
     * is the shape a file-global stripe grid exists to tile — covers neither of that stripe's grid lines, so
     * the staging area can never decide the stripe is whole and nothing it holds reaches the capture sink on
     * its own. Only the flush publishes it, and without the flush the bytes this read genuinely covered never
     * reach the coordinator's interval cover: the stripe stays uncommitted however many sibling reads tile the
     * rest of it.
     * <p>
     * The control is the assertion inside the drain. Every chunk has handed its piece over by then and the sink
     * is still empty, so the record below can only have come from the close path.
     */
    public void testClosingTheReadStagesTheStripeNoChunkCouldAnchor() throws Exception {
        int lineCount = 1000;
        String content = buildContent(lineCount);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));
        // A grid cell wider than the whole read, entered one byte past its left grid line: no chunk covers
        // either grid line, so no piece the staging area holds ever completes its cell.
        long stripeSize = 1L << 30;
        long baseFileOffset = 1L;

        ConcurrentMap<String, List<Map<String, Object>>> sink = ExternalStatsCapture.newSink();
        ExecutorService executor = Executors.newFixedThreadPool(8);
        String path = "memory://staging-flush.txt";
        // A small chunk size forces several chunks, so the pieces have to be joined before anything is left
        // partly covered.
        StripePieceLineReader reader = new StripePieceLineReader(1024, path);
        try {
            CloseableIterator<Page> outer = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                stream,
                null,
                List.of("line"),
                100,
                4,
                executor,
                ErrorPolicy.STRICT,
                null,
                baseFileOffset,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                sink,
                stripeSize,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            );
            try (outer) {
                while (outer.hasNext()) {
                    outer.next().releaseBlocks();
                }
                assertEquals(
                    "a stripe no chunk could anchor must be held, not published, while the read is still open",
                    0,
                    sink.getOrDefault(path, List.of()).size()
                );
            }
        } finally {
            executor.shutdownNow();
        }

        assertThat(
            "the read must be cut into several chunks, so their pieces have to be joined",
            reader.chunksRead(),
            Matchers.greaterThanOrEqualTo(2)
        );
        List<Map<String, Object>> staged = stagedFor(sink, path);
        assertEquals("closing the read must stage the stripe it left without a cover: " + staged, 1, staged.size());
        Map<String, Object> record = staged.get(0);
        assertEquals("over every row the read did cover", (Long) (long) lineCount, SourceStatisticsSerializer.extractRowCount(record));
        assertEquals(0L, record.get(ExternalStats.STRIPE_ORDINAL_KEY));
        assertNotEquals(
            "the read began inside the cell, so it anchors no left grid line",
            Boolean.TRUE,
            record.get(ExternalStats.STRIPE_AT_START_KEY)
        );
    }

    /** A snapshot of the contributions staged for {@code path}, copied under the sink list's own monitor. */
    private static List<Map<String, Object>> stagedFor(ConcurrentMap<String, List<Map<String, Object>>> sink, String path) {
        List<Map<String, Object>> staged = sink.get(path);
        if (staged == null) {
            return List.of();
        }
        synchronized (staged) {
            return List.copyOf(staged);
        }
    }

    /**
     * Wraps {@link LineFormatReader} so each chunk harvests its piece of every stripe its byte range overlapped
     * through the production {@link StripeStatsHarvester}, handing it to the stripe sink the read context
     * carries — the same close-hook shape as the production {@code CsvFormatReader} / {@code NdJsonPageIterator},
     * without their per-format column extraction. The geometry is the chunk's own: its file-global stats base
     * and the byte length of its buffer, so sibling chunks' pieces tile contiguously exactly as production's do.
     */
    private static class StripePieceLineReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private static final long MTIME = 1_700_000_000_000L;

        private static final List<DatasetField> SCHEMA = List.of(datasetColumn("line", DataType.KEYWORD, true));

        private final LineFormatReader delegate;
        private final String path;

        StripePieceLineReader(long minSegment, String path) {
            this.delegate = new LineFormatReader(minSegment);
            this.path = path;
        }

        /** How many chunks the coordinator handed this reader. */
        int chunksRead() {
            synchronized (delegate.seenContexts) {
                return delegate.seenContexts.size();
            }
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return delegate.recordSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return delegate.minimumSegmentSize();
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return delegate.metadata(object);
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            long chunkBytes = object.length();
            CloseableIterator<Page> inner = delegate.read(object, context);
            return new CloseableIterator<>() {
                private long rows = 0;

                @Override
                public boolean hasNext() {
                    return inner.hasNext();
                }

                @Override
                public Page next() {
                    Page page = inner.next();
                    rows += page.getPositionCount();
                    return page;
                }

                @Override
                public void close() throws IOException {
                    try {
                        inner.close();
                    } finally {
                        StripeStatsHarvester harvester = new StripeStatsHarvester(
                            context.statsStripeSize(),
                            context.statsFileFinal(),
                            context.statsStripeSink(),
                            context.statsMaxExtremumBytes()
                        );
                        harvester.getOrCreate(harvester.ordinalOf(context.statsBaseOffset())).rows = rows;
                        harvester.emit(path, context.statsBaseOffset(), chunkBytes, MTIME, "cfg", "read", true, SCHEMA);
                    }
                }
            };
        }

        @Override
        public String formatName() {
            return "test-stripe-piece-line";
        }

        @Override
        public List<String> fileExtensions() {
            return delegate.fileExtensions();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /**
     * Guards against reuse of {@code chunk.index % pageQueueRingSize} slots ahead of the consumer:
     * without {@code dispatchPermits} a fast parser could recycle buffers and interleave pages from
     * different chunk generations into the same queue while the consumer is still draining an earlier chunk.
     * <p>
     * Internally repeats {@value #SLOT_REUSE_REPEATS} times to make the race likely to surface on any single CI
     * run instead of relying on the framework's repeat-the-suite mechanism (which forbidden APIs disallows).
     */
    private static final int SLOT_REUSE_REPEATS = 20;

    public void testFastParserSlowConsumerPreservesOrder() throws Exception {
        int lineCount = 20_000;
        String content = buildContent(lineCount);
        byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);

        ExecutorService executor = Executors.newFixedThreadPool(16);
        try {
            for (int attempt = 0; attempt < SLOT_REUSE_REPEATS; attempt++) {
                InputStream stream = new ByteArrayInputStream(contentBytes);
                LineFormatReader reader = new LineFormatReader(1024);
                CloseableIterator<Page> iterator = StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    stream,
                    List.of("line"),
                    50,
                    8,
                    executor,
                    ErrorPolicy.STRICT
                );
                List<String> allLines = collectLinesSlow(iterator, 1);
                assertEquals("attempt " + attempt, lineCount, allLines.size());
                int prev = -1;
                for (String line : allLines) {
                    assertTrue(line, line.startsWith("line-"));
                    int ord = Integer.parseInt(line.substring("line-".length()), 10);
                    assertTrue("attempt " + attempt + ": lines must be strictly increasing, saw " + ord + " after " + prev, ord > prev);
                    prev = ord;
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Closing must unblock the segmentator when it is parked on {@code dispatchPermits.acquire()}
     * while no consumer drains permits — relies on {@code dispatchChunk} observing {@code closed} after a wake-up acquire.
     * <p>
     * Synchronisation is deterministic: we wait via {@link #assertBusy} until
     * {@link StreamingParallelParsingCoordinator.StreamingParallelIterator#isSegmentatorParkedOnDispatchPermits()}
     * returns {@code true}, then assert that {@link CloseableIterator#close()} returns within a generous
     * deadline. A timing-only sleep would leave the test passing for the wrong reason if the segmentator
     * happened to be blocked on {@code chunkQueue.put} or upstream {@code read()} instead.
     */
    public void testCloseWhileSegmentatorParkedOnDispatchPermit() throws Exception {
        int parallelism = 2;
        byte[] payload = new byte[100 * 1024];
        Arrays.fill(payload, (byte) 'x');
        for (int i = 127; i < payload.length - 1; i += 128) {
            payload[i] = '\n';
        }
        payload[payload.length - 1] = '\n';

        InputStream stream = new ByteArrayInputStream(payload);
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            LineFormatReader reader = new LineFormatReader(256);
            CloseableIterator<Page> iterator = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                stream,
                List.of("line"),
                50,
                parallelism,
                executor,
                ErrorPolicy.STRICT
            );
            StreamingParallelParsingCoordinator.StreamingParallelIterator streamingIterator =
                (StreamingParallelParsingCoordinator.StreamingParallelIterator) iterator;
            assertBusy(() -> assertTrue(streamingIterator.isSegmentatorParkedOnDispatchPermits()), 5, TimeUnit.SECONDS);
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            iterator.close();
            assertTrue("close() must return within 5s of segmentator being parked", System.nanoTime() <= deadlineNanos);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * {@code close()} must cancel a GET still inside {@code newStream} — {@code decompressedStream}
     * is null, so stream close is a no-op. The leaf unblocks on {@link StorageObject#close()}.
     */
    public void testCloseWhileNewStreamBlocked() throws Exception {
        CountDownLatch inOpen = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        StorageObject object = new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() throws IOException {
                inOpen.countDown();
                try {
                    if (release.await(15, TimeUnit.SECONDS) == false) {
                        throw new IOException("newStream was not unblocked by close");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                throw new IOException("read aborted");
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                return newStream();
            }

            @Override
            public void close() {
                release.countDown();
            }

            @Override
            public long length() {
                return 4L;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("mem://hung");
            }
        };
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iterator = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(256),
                object::newStream,
                object,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                new NoopCircuitBreaker("test"),
                ExternalReadCounters.NOOP,
                null,
                null
            );
            assertTrue("segmentator must enter newStream", inOpen.await(5, TimeUnit.SECONDS));
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            iterator.close();
            assertTrue("close() must return while newStream is still in flight", System.nanoTime() <= deadlineNanos);
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * Production gzip/zstd files hang <em>after</em> the leaf GET returns, inside
     * {@code codec.decompress} (header read), while {@code decompressedStream} is still null.
     * {@code abortTransport()} is then a deliberate no-op; iterator {@code close()} must still
     * return without waiting {@code CLOSE_TIMEOUT_SECONDS} by closing {@code inFlightRaw} through
     * the Retryable → Decompressing chain. Decoder teardown stays on the segmentator.
     */
    public void testIteratorCloseUnblocksGzipHeaderReadWhileDecompressedStreamNull() throws Exception {
        DecompressingStorageObjectTests.HeaderParkStorageObject leaf = new DecompressingStorageObjectTests.HeaderParkStorageObject();
        AtomicInteger decoderClosesOnCloser = new AtomicInteger();
        AtomicReference<Thread> closer = new AtomicReference<>();
        DecompressionCodec codec = DecompressingStorageObjectTests.countingGzip(decoderClosesOnCloser, closer);
        DecompressingStorageObject decompressing = new DecompressingStorageObject(leaf, codec);
        RetryableStorageObject retryable = new RetryableStorageObject(decompressing, RetryPolicy.NONE);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            CloseableIterator<Page> iterator = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(256),
                retryable::newStream,
                retryable,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                new NoopCircuitBreaker("test"),
                ExternalReadCounters.NOOP,
                null,
                null
            );
            assertTrue("segmentator must enter codec.decompress (gzip header parked)", leaf.inHeaderRead.await(5, TimeUnit.SECONDS));
            closer.set(Thread.currentThread());
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            iterator.close();
            assertTrue(
                "close() must return while decompressing gzip header, not wait CLOSE_TIMEOUT_SECONDS",
                System.nanoTime() <= deadlineNanos
            );
            assertEquals("closer must not close a decoder that does not exist yet", 0, decoderClosesOnCloser.get());
        } finally {
            leaf.release.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * Closing must unblock the segmentator when parsers are parked on a full page queue holding
     * every pool buffer. The segmentator may wait in a timed {@code bufferPool.poll()} or in
     * {@code putPageAndSignal} while inlining the FIFO head.
     * {@code close()} drains page queues in either case, so parsers (and an inlining segmentator)
     * unblock and pool waiters wake when buffers return or the timed poll observes close.
     * <p>
     * With parallelism 2 (1 falls back to a sequential read) the pool holds three buffers. Each chunk yields
     * more single-row pages than its page queue holds, and nothing consumes them, so parsers park
     * holding their buffers. We wait for that from the pool threads' stacks rather than a sleep.
     */
    public void testCloseWhileSegmentatorParkedOnBufferPool() throws Exception {
        byte[] payload = "abc\n".repeat(1024).getBytes(StandardCharsets.UTF_8);
        // Thread.getAllStackTraces() is forbidden, so track the pool's own threads to inspect their stacks.
        List<Thread> poolThreads = new CopyOnWriteArrayList<>();
        ExecutorService executor = Executors.newFixedThreadPool(6, runnable -> {
            Thread thread = new Thread(runnable);
            poolThreads.add(thread);
            return thread;
        });
        try (
            CloseableIterator<Page> iterator = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(256),
                new ByteArrayInputStream(payload),
                List.of("line"),
                1,
                2,
                executor,
                ErrorPolicy.STRICT
            )
        ) {
            assertBusy(
                () -> assertTrue(
                    "segmentator not parked on buffer poll or inline page-put",
                    isParkedOnBufferPollOrInlinePagePut(poolThreads)
                ),
                5,
                TimeUnit.SECONDS
            );
            CountDownLatch closed = new CountDownLatch(1);
            AtomicReference<Exception> closeFailure = new AtomicReference<>();
            Thread closer = new Thread(() -> {
                try {
                    iterator.close();
                } catch (Exception e) {
                    closeFailure.set(e);
                } finally {
                    closed.countDown();
                }
            });
            try {
                closer.start();
                assertTrue("close() must return within 10s of segmentator being parked", closed.await(10, TimeUnit.SECONDS));
            } finally {
                closer.join(TimeUnit.SECONDS.toMillis(10));
            }
            assertFalse("closer must exit after close", closer.isAlive());
            assertNull(closeFailure.get());
            executor.shutdown();
            assertTrue("segmentator and parsers must exit after close", executor.awaitTermination(10, TimeUnit.SECONDS));
        } finally {
            // Resource closure drains full page queues even when the parking assertion fails.
            // Interrupting first could leave parsers retrying the POISON put on a full queue.
            executor.shutdownNow();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    /**
     * An interrupt of the segmentator in {@code waitForRecycledBuffer} must fail the read.
     * Parallelism 2 uses a 3-buffer pool. Every parser is gated so those buffers stay in flight;
     * {@code execute} waits until the parser has entered the gate so the segmentator cannot inline
     * the chunk and park on {@code putPage} instead. Production drain ({@code tryAdvanceOrPark} /
     * {@code isExhausted}) must throw, not treat the exit as EOF.
     */
    public void testSegmentatorInterruptedWaitingForBufferFailsTheRead() throws Exception {
        int lineCount = 2000;
        int chunkSize = 64;
        int parallelism = 2;
        CountDownLatch gate = new CountDownLatch(1);
        AtomicInteger parsersAtGate = new AtomicInteger();
        List<Thread> poolThreads = new CopyOnWriteArrayList<>();
        ExecutorService pool = Executors.newFixedThreadPool(6, runnable -> {
            Thread thread = new Thread(runnable);
            poolThreads.add(thread);
            return thread;
        });
        AtomicBoolean segmentatorSubmitted = new AtomicBoolean();
        Executor executor = command -> {
            if (segmentatorSubmitted.compareAndSet(false, true)) {
                pool.execute(command);
                return;
            }
            int before = parsersAtGate.get();
            pool.execute(command);
            try {
                assertBusy(() -> assertThat(parsersAtGate.get(), Matchers.greaterThan(before)), 5, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new RuntimeException("parser never entered the read gate", e);
            }
        };
        CloseableIterator<Page> iterator = null;
        try {
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                new AllChunksGatedLineFormatReader(chunkSize, gate, parsersAtGate),
                new ByteArrayInputStream(buildContent(lineCount).getBytes(StandardCharsets.UTF_8)),
                List.of("line"),
                8,
                parallelism,
                executor,
                ErrorPolicy.STRICT
            );
            iterator = it;
            AtomicReference<Thread> segmentator = new AtomicReference<>();
            assertBusy(() -> {
                Thread found = findParkedWaitForRecycledBufferThread(poolThreads);
                assertNotNull("segmentator never parked in waitForRecycledBuffer", found);
                segmentator.set(found);
            }, 10, TimeUnit.SECONDS);

            segmentator.get().interrupt();
            gate.countDown();

            RuntimeException ex = expectThrows(RuntimeException.class, () -> drainLinesViaTryAdvanceOrPark(it));
            String chain = ex.toString() + (ex.getCause() != null ? " | cause: " + ex.getCause() : "");
            assertThat(chain, Matchers.containsString("InterruptedException"));
        } finally {
            gate.countDown();
            if (iterator != null) {
                try {
                    iterator.close();
                } catch (IOException ignored) {}
            }
            pool.shutdownNow();
            pool.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    private static boolean isParkedOnBufferPollOrInlinePagePut(List<Thread> threads) {
        String iteratorClass = StreamingParallelParsingCoordinator.StreamingParallelIterator.class.getName();
        for (Thread thread : threads) {
            Thread.State state = thread.getState();
            if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING) {
                continue;
            }
            StackTraceElement[] stack = thread.getStackTrace();
            boolean bufferWait = Arrays.stream(stack)
                .anyMatch(frame -> frame.getClassName().equals(iteratorClass) && frame.getMethodName().equals("waitForRecycledBuffer"));
            boolean poll = Arrays.stream(stack)
                .anyMatch(frame -> frame.getClassName().equals(ArrayBlockingQueue.class.getName()) && frame.getMethodName().equals("poll"));
            if (state == Thread.State.TIMED_WAITING && bufferWait && poll) {
                return true;
            }
            boolean pagePut = Arrays.stream(stack)
                .anyMatch(frame -> frame.getClassName().equals(iteratorClass) && frame.getMethodName().equals("putPageAndSignal"));
            boolean inline = Arrays.stream(stack)
                .anyMatch(
                    frame -> frame.getClassName().equals(iteratorClass)
                        && (frame.getMethodName().equals("runOneQueuedInline")
                            || frame.getMethodName().equals("dispatchChunk")
                            || frame.getMethodName().equals("inlineLeftoverQueuedChunks"))
                );
            if (state == Thread.State.WAITING && pagePut && inline) {
                return true;
            }
        }
        return false;
    }

    /**
     * On a fresh iterator with no chunks yet dispatched, {@link CloseableIterator#waitForReady()} must
     * NOT complete synchronously — it must register a listener that fires only when the segmentator
     * publishes the first chunk or reaches EOF. This is the core consumer-yield contract that lets the
     * producer-loop release its executor slot back to the pool while parser/segmenter sub-tasks run.
     * Without it, the producer-loop would spin inside {@code hasNext()} holding the slot, deadlocking
     * the pool on multi-file gzip globs with default {@code external_parsing_parallelism = cores}.
     */
    public void testWaitForReadyParksUntilFirstChunkOrEof() throws Exception {
        // Synthesize a stream the segmenter cannot yet make progress on by gating it behind a latch
        // wired into a slow read.
        CountDownLatch unblockRead = new CountDownLatch(1);
        byte[] payload = "line-0\nline-1\n".getBytes(StandardCharsets.UTF_8);
        InputStream gatedStream = new InputStream() {
            int pos = 0;

            @Override
            public int read() throws IOException {
                if (pos == 0) {
                    try {
                        unblockRead.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("interrupted", e);
                    }
                }
                if (pos >= payload.length) return -1;
                return payload[pos++] & 0xff;
            }
        };
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(1024);
            CloseableIterator<Page> iterator = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                gatedStream,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT
            );
            org.elasticsearch.action.support.SubscribableListener<Void> ready = iterator.waitForReady();
            assertFalse("waitForReady must NOT complete before any chunk is dispatched", ready.isDone());
            // Now unblock the segmenter; it dispatches chunk 0 → signalReady fires → listener completes.
            unblockRead.countDown();
            assertBusy(() -> assertTrue("ready listener must fire after first chunk dispatched", ready.isDone()), 5, TimeUnit.SECONDS);
            iterator.close();
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * When a chunk's page is already in {@code pageQueues[currentSlot]}, {@link CloseableIterator#waitForReady()}
     * must complete synchronously — the consumer can drain without yielding.
     */
    public void testWaitForReadyImmediateWhenPageAlreadyAvailable() throws Exception {
        String content = buildContent(20);
        InputStream stream = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(1024);
            CloseableIterator<Page> iterator = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                stream,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT
            );
            // Wait until the iterator has produced at least one page worth of work, then check ready.
            assertBusy(() -> assertTrue(iterator.hasNext()), 5, TimeUnit.SECONDS);
            org.elasticsearch.action.support.SubscribableListener<Void> ready = iterator.waitForReady();
            assertTrue("waitForReady must complete immediately when a page is buffered or available", ready.isDone());
            collectLines(iterator);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Closing while a consumer is parked on {@link CloseableIterator#waitForReady()} must complete
     * the listener so the producer-loop doesn't leak its registered callback past iterator shutdown.
     */
    public void testWaitForReadyResolvesOnClose() throws Exception {
        CountDownLatch unblockRead = new CountDownLatch(1);
        InputStream gatedStream = new InputStream() {
            @Override
            public int read() throws IOException {
                try {
                    unblockRead.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted", e);
                }
                return -1;
            }
        };
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(1024);
            CloseableIterator<Page> iterator = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                gatedStream,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT
            );
            org.elasticsearch.action.support.SubscribableListener<Void> ready = iterator.waitForReady();
            assertFalse("waitForReady must NOT complete while stream is gated", ready.isDone());
            iterator.close();
            assertBusy(() -> assertTrue("ready listener must fire after close()", ready.isDone()), 5, TimeUnit.SECONDS);
            unblockRead.countDown();
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Regression test for the producer-loop pool-exhaustion deadlock: verifies that many file
     * readers can drain against a tiny shared executor pool without one iterator's producer-loop
     * blocking the sub-tasks that another iterator (or its own) needs to make progress. Pre-fix,
     * {@code F} file readers with {@code external_parsing_parallelism = N} submitted {@code F × (1 + N)}
     * sub-tasks plus {@code F} producer-loop drivers — a pool of {@code F × (2 + N)} threads.
     * With a smaller pool, producer-loops blocked inside {@code hasNext()} occupy slots that their
     * sub-tasks need; post-fix, producer-loops yield via {@link CloseableIterator#waitForReady()}
     * so the deadlock can't form.
     */
    public void testConcurrentFileReadersWithUndersizedPoolDoNotDeadlock() throws Exception {
        int fileCount = 8;
        int parsingParallelism = 4;
        // Pool size strictly less than F + F * (1 + parsingParallelism) so the pre-fix code would have
        // sub-tasks queued behind producer-loops indefinitely.
        int poolSize = 6;
        ExecutorService executor = Executors.newFixedThreadPool(poolSize);
        java.util.List<CloseableIterator<Page>> iterators = new java.util.ArrayList<>();
        try {
            for (int f = 0; f < fileCount; f++) {
                InputStream s = new ByteArrayInputStream(buildContent(50).getBytes(StandardCharsets.UTF_8));
                LineFormatReader reader = new LineFormatReader(1024);
                iterators.add(
                    StreamingParallelParsingCoordinator.parallelRead(
                        reader,
                        s,
                        List.of("line"),
                        50,
                        parsingParallelism,
                        executor,
                        ErrorPolicy.STRICT
                    )
                );
            }
            // Drain all iterators on a SINGLE consumer thread (= mimics the producer-loop pattern of
            // one driver per iterator, all competing for the same pool). Without the waitForReady
            // yield this would deadlock; with it, each iterator's hasNext() forces a sub-task slot
            // to free up before the producer-loop reclaims it.
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            for (CloseableIterator<Page> it : iterators) {
                // We don't have a producer-loop here so we can't directly test the yield from inside
                // hasNext(). Instead we exercise the same waitForReady contract that the producer-loop
                // depends on: until it is done, the iterator should NOT claim more page-emitting work.
                while (it.hasNext()) {
                    if (System.nanoTime() > deadlineNanos) {
                        fail("iterator did not drain within 60s — likely deadlock");
                    }
                    Page p = it.next();
                    p.releaseBlocks();
                }
                it.close();
            }
        } finally {
            for (CloseableIterator<Page> it : iterators) {
                try {
                    it.close();
                } catch (IOException ignored) {}
            }
            executor.shutdownNow();
        }
    }

    /**
     * Stress test the consumer's EOF predicate against the race between the segmentator's final
     * {@code chunksDispatched.incrementAndGet()} and the dispatched parser task's
     * {@code tasksOutstanding.decrementAndGet()} in its {@code finally} block. The EOF condition
     * — {@code tasksOutstanding == 0} then {@code currentChunk >= chunksDispatched} — must be re-checked
     * after the apparent-empty branch of {@code takeNextPage}. {@code isReadyNow} / {@code producersDoneAndDrained}
     * read {@code tasksOutstanding} first; the reverse order is the race. Without the re-read, the consumer
     * can return false while a parser is mid-page-publish, dropping the last chunk's rows.
     * <p>
     * Tiny chunks plus a small input plus high parallelism maximises the chance the consumer
     * arrives at the EOF check exactly inside the dispatch / decrement window. A regression that
     * reorders the writes or removes the re-read drops a chunk in a small fraction of iterations
     * and trips the exact-row-count or ordering assertion below within a few hundred runs.
     * <p>
     * Lifted from <a href="https://github.com/elastic/elasticsearch/pull/148802">#148802</a>
     * (closed in favour of this PR's broader fix shape); the test is portable because it asserts
     * only the externally-visible contract (row count + ordering across {@code N} iterations),
     * not the internal counter names. Production async drain uses {@code tryAdvanceOrPark} rather
     * than {@code hasNext}; see {@link #testAsyncDrainGzipChunksKeepsEveryRow}.
     */
    public void testStressEofDetectionRace() throws Exception {
        int iterations = 1000;
        int lineCount = 50;
        int parallelism = 8;
        int batchSize = 4;
        int chunkSize = 32;

        String content = buildContent(lineCount);
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newFixedThreadPool(parallelism + 1);
        try {
            for (int iter = 0; iter < iterations; iter++) {
                LineFormatReader reader = new LineFormatReader(chunkSize);
                List<String> got = collectLines(
                    StreamingParallelParsingCoordinator.parallelRead(
                        reader,
                        new ByteArrayInputStream(bytes),
                        List.of("line"),
                        batchSize,
                        parallelism,
                        executor,
                        ErrorPolicy.STRICT
                    )
                );
                assertEquals("iter " + iter, lineCount, got.size());
                for (int i = 0; i < lineCount; i++) {
                    assertEquals("iter " + iter + " line " + i, "line-" + String.format(Locale.ROOT, "%04d", i), got.get(i));
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Production BWC gzip/S3 STATS failures (#161557, #161664, #161666) lost whole decompressed
     * chunks on the async drain path. Fill size is the compressed length, so a small gzip file
     * becomes many chunks; {@code waitForReady} + {@code tryAdvanceOrPark} must still yield every
     * row. {@link #testStressEofDetectionRace} drains via blocking {@code hasNext} and cannot
     * catch a premature EOF there.
     */
    public void testAsyncDrainGzipChunksKeepsEveryRow() throws Exception {
        int iterations = 50;
        int parallelism = 3;
        byte[] original = repeatingLines(32 * 1024);
        int lineCount = newlineCount(original);
        byte[] compressed = gzipBytes(original);
        assertThat((long) compressed.length, Matchers.lessThan((long) original.length));

        ExecutorService executor = Executors.newFixedThreadPool(parallelism + 1);
        try {
            for (int iter = 0; iter < iterations; iter++) {
                StorageObject raw = new KnownLengthBytesObject(compressed, compressed.length);
                DecompressingStorageObject decompressing = new DecompressingStorageObject(raw, new GzipDecompressionCodec());
                LineFormatReader reader = new LineFormatReader(4 * 1024 * 1024);
                List<String> got;
                try (
                    InputStream stream = decompressing.newStream();
                    CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                        reader,
                        stream,
                        decompressing,
                        List.of("line"),
                        16,
                        parallelism,
                        executor,
                        ErrorPolicy.STRICT,
                        null,
                        0L,
                        SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                        null,
                        -1L,
                        StripeColumnScope.PROJECTED,
                        FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                        StreamingParallelParsingCoordinator.WarningSinks.NONE,
                        StreamingSegmentatorAdmission.unbounded(),
                        new NoopCircuitBreaker("streaming-parse-test"),
                        ExternalReadCounters.NOOP,
                        null
                    )
                ) {
                    got = drainLinesViaTryAdvanceOrPark(it);
                }
                assertEquals("iter " + iter, lineCount, got.size());
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Same gated inter-chunk gap as {@link #testProducerLoopDoesNotDropRowsAcrossDeterministicPoisonGap}
     * but drained with production {@code tryAdvanceOrPark} (no {@code hasNext} fallback). A lone
     * POISON must park, not declare EOF. Wait until the drain parks at chunk 1 before opening the
     * gate so a late chunk-0 POISON cannot skip the gap. Leftover empty-polls after drain are not
     * producer work, so {@code isExhausted()} stays true (#164484).
     */
    public void testTryAdvanceOrParkDoesNotDropRowsAcrossDeterministicPoisonGap() throws Exception {
        int linesPerFile = 2000;
        int chunkSize = 64;
        int batchSize = 8;
        int parsingParallelism = 4;

        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch gatedReached = new CountDownLatch(1);
        CountDownLatch parkedAtGap = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(6);
        PlainActionFuture<List<String>> done = new PlainActionFuture<>();
        CloseableIterator<Page> it = null;
        try {
            GatedLineFormatReader reader = new GatedLineFormatReader(chunkSize, 1, gate, gatedReached);
            InputStream s = new ByteArrayInputStream(buildContent(linesPerFile).getBytes(StandardCharsets.UTF_8));
            it = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                s,
                List.of("line"),
                batchSize,
                parsingParallelism,
                pool,
                ErrorPolicy.STRICT
            );
            CloseableIterator<Page> iter = it;
            pool.execute(() -> {
                try {
                    done.onResponse(drainLinesViaTryAdvanceOrPark(iter, chunk -> {
                        if (chunk >= 1) {
                            parkedAtGap.countDown();
                        }
                    }));
                } catch (Exception e) {
                    done.onFailure(e);
                }
            });

            assertTrue("gated chunk parser never reached", gatedReached.await(30, TimeUnit.SECONDS));
            assertTrue("drain never parked at the chunk-0→chunk-1 POISON gap", parkedAtGap.await(30, TimeUnit.SECONDS));
            assertFalse("tryAdvanceOrPark drain wrongly concluded EOF at a mid-stream POISON gap", done.isDone());

            gate.countDown();
            List<String> rows = done.actionGet(TimeValue.timeValueSeconds(30));
            assertEquals("every row across the gated gap must be delivered", linesPerFile, rows.size());
            assertTrue("drain finished so the iterator must be exhausted", iter.isExhausted());
            for (int i = 0; i < linesPerFile; i++) {
                assertEquals("row order preserved across the gap", "line-" + String.format(Locale.ROOT, "%04d", i), rows.get(i));
            }
        } finally {
            gate.countDown();
            if (it != null) {
                try {
                    it.close();
                } catch (IOException ignored) {}
            }
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    /**
     * Leftover {@code runParserOnce} after an inline steal empty-polls. That is not producer work:
     * drain can already be at EOF with unstarted leftovers, and running them must not increment
     * {@code tasksOutstanding} or flip {@code isExhausted()} (#164484). Do not count at submit: a
     * rejected {@code execute} would stick the counter, and a drain waiting on queued leftovers
     * deadlocks when it holds the only free pool slot.
     */
    public void testLeftoverEmptyPollDoesNotFlipExhausted() throws Exception {
        int linesPerFile = 2000;
        int chunkSize = 64;
        int batchSize = 8;
        int parsingParallelism = 4;

        ExecutorService pool = Executors.newFixedThreadPool(6);
        AtomicReference<Runnable> segmentator = new AtomicReference<>();
        List<Runnable> parserTasks = new CopyOnWriteArrayList<>();
        CountDownLatch releaseEmptyPoll = new CountDownLatch(1);
        Executor executor = command -> {
            if (segmentator.compareAndSet(null, command)) {
                pool.execute(command);
                return;
            }
            parserTasks.add(command);
        };
        StreamingParallelParsingCoordinator.StreamingParallelIterator it = null;
        Future<?> leftoverEmptyPoll = null;
        try {
            it = (StreamingParallelParsingCoordinator.StreamingParallelIterator) StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(chunkSize),
                new ByteArrayInputStream(buildContent(linesPerFile).getBytes(StandardCharsets.UTF_8)),
                List.of("line"),
                batchSize,
                parsingParallelism,
                executor,
                ErrorPolicy.STRICT
            );
            StreamingParallelParsingCoordinator.StreamingParallelIterator iter = it;
            List<String> rows = drainLinesViaTryAdvanceOrPark(iter);
            assertEquals(linesPerFile, rows.size());
            assertFalse("dispatch must have submitted leftover parser tasks", parserTasks.isEmpty());
            assertTrue("drain EOF is not waiting on unstarted leftover empty-polls", iter.isExhausted());
            CountDownLatch emptyPollReached = new CountDownLatch(1);
            iter.afterEmptyPoll = () -> {
                emptyPollReached.countDown();
                try {
                    if (releaseEmptyPoll.await(30, TimeUnit.SECONDS) == false) {
                        throw new AssertionError("timed out holding leftover empty-poll");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    // CountDownLatch.await throws on a pre-set interrupt even when the latch is
                    // already 0. finally's shutdownNow races the parked leftover after release.
                    if (releaseEmptyPoll.getCount() > 0) {
                        throw new AssertionError("interrupted holding leftover empty-poll", e);
                    }
                }
            };
            leftoverEmptyPoll = pool.submit(parserTasks.remove(0));
            assertTrue("leftover empty-poll never entered consumeChunk", emptyPollReached.await(30, TimeUnit.SECONDS));
            assertTrue("in-flight leftover empty-poll must not flip EOF", iter.isExhausted());
            iter.afterEmptyPoll = null;
            releaseEmptyPoll.countDown();
            leftoverEmptyPoll.get(30, TimeUnit.SECONDS);
            leftoverEmptyPoll = null;
            for (Runnable leftover : parserTasks) {
                leftover.run();
            }
            assertTrue("empty-poll must not revive outstanding work", iter.isExhausted());
        } finally {
            releaseEmptyPoll.countDown();
            if (leftoverEmptyPoll != null) {
                try {
                    leftoverEmptyPoll.get(10, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    // teardown: the hook already failed or the latch timed out
                }
            }
            if (it != null) {
                it.afterEmptyPoll = null;
                try {
                    it.close();
                } catch (IOException ignored) {}
            }
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    /**
     * Leftover parser after an inline steal can publish into a chunk that {@code dispatchChunk}
     * has offered but not yet counted. Readiness must use the same {@code chunksDispatched} guard
     * as {@code takeNextPage}, otherwise {@code tryAdvanceOrPark} sees done+null+not-exhausted and
     * hits its retry-cap assert (#162111).
     */
    public void testPageReadyIgnoresUncountedOfferedChunk() throws Exception {
        int lineCount = 40;
        int chunkSize = 32;
        int batchSize = 8;
        int parallelism = 2;

        CountDownLatch offeredChunk1 = new CountDownLatch(1);
        CountDownLatch releaseChunk1 = new CountDownLatch(1);
        AtomicReference<Runnable> segmentator = new AtomicReference<>();
        ExecutorService pool = Executors.newFixedThreadPool(4);
        Executor executor = command -> {
            if (segmentator.compareAndSet(null, command)) {
                return;
            }
            pool.execute(command);
        };
        StreamingParallelParsingCoordinator.StreamingParallelIterator it = null;
        try {
            it = (StreamingParallelParsingCoordinator.StreamingParallelIterator) StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(chunkSize),
                new ByteArrayInputStream(buildContent(lineCount).getBytes(StandardCharsets.UTF_8)),
                List.of("line"),
                batchSize,
                parallelism,
                executor,
                ErrorPolicy.STRICT
            );
            it.afterOfferBeforeDispatchCount = index -> {
                if (index != 1) {
                    return;
                }
                offeredChunk1.countDown();
                try {
                    if (releaseChunk1.await(30, TimeUnit.SECONDS) == false) {
                        throw new AssertionError("timed out holding dispatch of chunk 1");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("interrupted holding dispatch of chunk 1", e);
                }
            };
            Runnable start = segmentator.get();
            assertNotNull("admission must submit the segmentator", start);
            pool.execute(start);

            assertTrue("chunk 1 never offered", offeredChunk1.await(30, TimeUnit.SECONDS));

            List<String> rows = new ArrayList<>();
            BytesRef scratch = new BytesRef();
            // Drain chunk 0 with tryAdvance only. waitForReady would skip the chunk-0 POISON,
            // sit on the uncounted gap, and park with no one to wake it.
            long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (it.consumerChunkIndex() < 1) {
                if (System.nanoTime() > drainDeadline) {
                    fail("timed out draining chunk 0 before the uncounted gap");
                }
                Page page = it.tryAdvance();
                if (page != null) {
                    BytesRefBlock block = page.getBlock(0);
                    for (int i = 0; i < block.getPositionCount(); i++) {
                        rows.add(block.getBytesRef(i, scratch).utf8ToString());
                    }
                    page.releaseBlocks();
                    continue;
                }
                Thread.onSpinWait();
            }
            assertEquals("consumer must sit on the uncounted gap", 1, it.consumerChunkIndex());
            assertThat(rows.size(), Matchers.both(Matchers.greaterThan(0)).and(Matchers.lessThan(lineCount)));

            it.runParserOnce();
            assertTrue("leftover parser must have published into the uncounted slot", it.uncountedSlotHasPage());
            assertFalse("gap is not EOF", it.isExhausted());

            SubscribableListener<Void> ready = it.waitForReady();
            assertFalse("page in an offered-but-uncounted slot must not report ready", ready.isDone());

            Holder<SubscribableListener<Void>> blockedOn = new Holder<>();
            Page raced = ExternalSourceDrainUtils.tryAdvanceOrPark(it, blockedOn);
            if (raced != null) {
                raced.releaseBlocks();
            }
            assertNull("uncounted chunk must not be readable yet", raced);
            assertNotNull("drain must park until chunksDispatched catches up", blockedOn.get());
            assertFalse("parked listener must not be done until dispatch count advances", blockedOn.get().isDone());

            releaseChunk1.countDown();
            awaitListener(blockedOn.get());

            rows.addAll(drainLinesViaTryAdvanceOrPark(it));
            assertEquals(lineCount, rows.size());
            for (int i = 0; i < lineCount; i++) {
                assertEquals("line-" + String.format(Locale.ROOT, "%04d", i), rows.get(i));
            }
        } finally {
            releaseChunk1.countDown();
            if (it != null) {
                try {
                    it.close();
                } catch (IOException ignored) {}
            }
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    /**
     * {@code putPoisonAndSignal} must not re-set the interrupt flag inside {@code queue.put}.
     * After one interrupt that loop would throw immediately and the parser would spin until
     * suite leak. Close drains the full slot, so the parser must exit and join promptly.
     * Parallelism 2 is required: 1 falls back to a sequential read.
     */
    public void testPoisonPutInterruptExitsOnClose() throws Exception {
        int pageQueueCapacity = StreamingParallelParsingCoordinator.StreamingParallelIterator.PAGE_QUEUE_CAPACITY;
        List<Thread> poolThreads = new CopyOnWriteArrayList<>();
        ExecutorService executor = Executors.newFixedThreadPool(6, runnable -> {
            Thread thread = new Thread(runnable);
            poolThreads.add(thread);
            return thread;
        });
        try (
            CloseableIterator<Page> iterator = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(1024),
                new ByteArrayInputStream(buildContent(pageQueueCapacity).getBytes(StandardCharsets.UTF_8)),
                List.of("line"),
                1,
                2,
                executor,
                ErrorPolicy.STRICT
            )
        ) {
            AtomicReference<Thread> parser = new AtomicReference<>();
            assertBusy(() -> {
                Thread found = findParkedPoisonPutThread(poolThreads);
                assertNotNull("parser never blocked in putPoisonAndSignal", found);
                parser.set(found);
            }, 10, TimeUnit.SECONDS);

            parser.get().interrupt();
            CountDownLatch closed = new CountDownLatch(1);
            AtomicReference<Exception> closeFailure = new AtomicReference<>();
            Thread closer = new Thread(() -> {
                try {
                    iterator.close();
                } catch (Exception e) {
                    closeFailure.set(e);
                } finally {
                    closed.countDown();
                }
            }, "poison-put-closer");
            try {
                closer.start();
                assertTrue("close() must return after poison-put interrupt", closed.await(10, TimeUnit.SECONDS));
            } finally {
                closer.join(TimeUnit.SECONDS.toMillis(10));
            }
            assertFalse("closer must exit after close", closer.isAlive());
            assertNull(closeFailure.get());
            executor.shutdown();
            assertTrue("parser spun after poison-put interrupt; pool did not terminate", executor.awaitTermination(10, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    /**
     * Faithful reproduction of the production multi-file text-read deadlock (elastic/elasticsearch#153056),
     * draining the RAW coordinator iterator. {@code F} real streaming iterators, each multi-chunk (small)
     * chunkSize, large content), are drained by a producer-loop emulator that mirrors
     * {@code AsyncExternalSourceOperatorFactory#drainHotPath} and runs on the SAME bounded pool as each
     * coordinator's segmentator + one-shot parser tasks — the production wiring collapse. A big machine's
     * saturation is emulated with a deliberately small pool.
     * <p>
     * Pre-fix, the emulator saw {@code waitForReady().isDone()} on a lone {@code POISON} end-of-chunk marker,
     * called {@code hasNext()}, and BLOCKED on the parser latch across the inter-chunk gap — pinning pool
     * threads until every thread was wedged and no parser could run. Post-fix ({@code isReadyNow} consumes the
     * POISON so readiness reflects a real page or EOF) the drain parks instead, freeing the thread. Timed out
     * (deadlocked) on {@code main} before the fix; completes after.
     */
    public void testConcurrentProducerLoopsOnSharedPoolDoNotDeadlock() throws Exception {
        assertConcurrentProducerLoopsDrainWithoutDeadlock(false);
    }

    /**
     * Same deadlock reproduction, but draining THROUGH {@link StatsCapturingIterator} — the production drain
     * path wraps the coordinator in pass-through iterators. Those wrappers inherit the default immediately-done
     * {@link CloseableIterator#waitForReady()}, which would swallow the coordinator's honest signal and send the
     * drain straight into a blocking {@code hasNext()}. This exercises the wrapper {@code waitForReady()}
     * forwarding (Fix 2b): without it, this deadlocks even with the coordinator-level fix.
     */
    public void testConcurrentProducerLoopsThroughStatsCapturingWrapperDoNotDeadlock() throws Exception {
        assertConcurrentProducerLoopsDrainWithoutDeadlock(true);
    }

    private void assertConcurrentProducerLoopsDrainWithoutDeadlock(boolean wrapWithStatsCapturing) throws Exception {
        int fileCount = 4;
        int parsingParallelism = 4;
        int poolSize = 6;
        int linesPerFile = 4000;
        int chunkSize = 64; // many chunks per file → long-lived segmentators + real POISON gaps
        int batchSize = 8;

        ExecutorService pool = Executors.newFixedThreadPool(poolSize);
        List<CloseableIterator<Page>> iterators = new ArrayList<>();
        List<PlainActionFuture<Integer>> dones = new ArrayList<>();
        try {
            for (int f = 0; f < fileCount; f++) {
                InputStream s = new ByteArrayInputStream(buildContent(linesPerFile).getBytes(StandardCharsets.UTF_8));
                LineFormatReader reader = new LineFormatReader(chunkSize);
                CloseableIterator<Page> raw = StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    s,
                    List.of("line"),
                    batchSize,
                    parsingParallelism,
                    pool,
                    ErrorPolicy.STRICT
                );
                CloseableIterator<Page> it = wrapWithStatsCapturing
                    ? StatsCapturingIterator.wrap(raw, ExternalStatsCapture.newSink())
                    : raw;
                iterators.add(it);
                PlainActionFuture<Integer> done = new PlainActionFuture<>();
                dones.add(done);
                pool.execute(() -> drainViaProducerLoop(it, pool, new AtomicInteger(), done));
            }
            int totalRows = 0;
            for (PlainActionFuture<Integer> d : dones) {
                totalRows += d.actionGet(TimeValue.timeValueSeconds(30)); // deadlock => timeout => failure
            }
            assertEquals(fileCount * linesPerFile, totalRows);
        } finally {
            for (CloseableIterator<Page> it : iterators) {
                try {
                    it.close();
                } catch (IOException ignored) {}
            }
            pool.shutdownNow();
        }
    }

    /**
     * Proves the "EOF-drop" scenario cannot occur in the real coordinator, deterministically. A gated reader
     * blocks the parse of chunk index 1 until the test releases it, so the producer-loop drain is forced to the
     * exact inter-chunk gap the draft feared: chunk 0 fully drained (its POISON at the slot head), chunk 1 still
     * parsing. While the gate is held the drain must NOT conclude EOF (which would drop every later chunk); it
     * must park and wait. After release, every row of every chunk must be delivered in order.
     */
    public void testProducerLoopDoesNotDropRowsAcrossDeterministicPoisonGap() throws Exception {
        int linesPerFile = 2000;
        int chunkSize = 64; // many chunks; chunk index 1 is gated
        int batchSize = 8;
        int parsingParallelism = 4;

        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch gatedReached = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(6);
        OrderCapturingSink rows = new OrderCapturingSink();
        PlainActionFuture<Integer> done = new PlainActionFuture<>();
        CloseableIterator<Page> it = null;
        try {
            GatedLineFormatReader reader = new GatedLineFormatReader(chunkSize, 1, gate, gatedReached);
            InputStream s = new ByteArrayInputStream(buildContent(linesPerFile).getBytes(StandardCharsets.UTF_8));
            it = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                s,
                List.of("line"),
                batchSize,
                parsingParallelism,
                pool,
                ErrorPolicy.STRICT
            );
            CloseableIterator<Page> iter = it;
            pool.execute(() -> drainViaProducerLoopCollecting(iter, pool, rows, done));

            // Chunk 1's parser has entered read() and is blocked on the gate: the drain is now at (or racing into)
            // the chunk-0→chunk-1 POISON gap with more chunks still to come.
            assertTrue("gated chunk parser never reached", gatedReached.await(30, TimeUnit.SECONDS));
            // The drain must not have concluded EOF while chunk 1 (and everything after it) is still unparsed —
            // that is exactly the silent EOF-drop the draft feared. Give it a beat to (wrongly) finish if it would.
            Thread.sleep(200);
            assertFalse("producer-loop drain wrongly concluded EOF at a mid-stream POISON gap", done.isDone());

            gate.countDown();
            int total = done.actionGet(TimeValue.timeValueSeconds(30));
            assertEquals("every row across the gated gap must be delivered", linesPerFile, total);
            for (int i = 0; i < linesPerFile; i++) {
                assertEquals("row order preserved across the gap", "line-" + String.format(Locale.ROOT, "%04d", i), rows.lines.get(i));
            }
        } finally {
            gate.countDown();
            if (it != null) {
                try {
                    it.close();
                } catch (IOException ignored) {}
            }
            pool.shutdownNow();
        }
    }

    /** Mirrors {@code AsyncExternalSourceOperatorFactory#drainHotPath}: yields the pool thread on not-ready. */
    private static void drainViaProducerLoop(
        CloseableIterator<Page> it,
        Executor pool,
        AtomicInteger rows,
        PlainActionFuture<Integer> done
    ) {
        try {
            while (true) {
                SubscribableListener<Void> ready = it.waitForReady();
                if (ready.isDone() == false) {
                    ready.addListener(
                        ActionListener.wrap(v -> pool.execute(() -> drainViaProducerLoop(it, pool, rows, done)), done::onFailure)
                    );
                    return;
                }
                Page p = it.tryAdvance();
                if (p == null) {
                    SubscribableListener<Void> recheck = it.waitForReady();
                    if (recheck.isDone()) {
                        if (it.hasNext() == false) {
                            done.onResponse(rows.get());
                            return;
                        }
                        p = it.next();
                    } else {
                        recheck.addListener(
                            ActionListener.wrap(v -> pool.execute(() -> drainViaProducerLoop(it, pool, rows, done)), done::onFailure)
                        );
                        return;
                    }
                }
                rows.addAndGet(p.getPositionCount());
                p.releaseBlocks();
            }
        } catch (Exception e) {
            done.onFailure(e);
        }
    }

    /** As {@link #drainViaProducerLoop} but records the decoded lines (order-preserving) for the EOF-drop assertions. */
    private static void drainViaProducerLoopCollecting(
        CloseableIterator<Page> it,
        Executor pool,
        OrderCapturingSink sink,
        PlainActionFuture<Integer> done
    ) {
        try {
            BytesRef scratch = new BytesRef();
            while (true) {
                SubscribableListener<Void> ready = it.waitForReady();
                if (ready.isDone() == false) {
                    ready.addListener(
                        ActionListener.wrap(v -> pool.execute(() -> drainViaProducerLoopCollecting(it, pool, sink, done)), done::onFailure)
                    );
                    return;
                }
                Page p = it.tryAdvance();
                if (p == null) {
                    SubscribableListener<Void> recheck = it.waitForReady();
                    if (recheck.isDone()) {
                        if (it.hasNext() == false) {
                            done.onResponse(sink.lines.size());
                            return;
                        }
                        p = it.next();
                    } else {
                        recheck.addListener(
                            ActionListener.wrap(
                                v -> pool.execute(() -> drainViaProducerLoopCollecting(it, pool, sink, done)),
                                done::onFailure
                            )
                        );
                        return;
                    }
                }
                BytesRefBlock block = p.getBlock(0);
                for (int i = 0; i < block.getPositionCount(); i++) {
                    sink.lines.add(block.getBytesRef(i, scratch).utf8ToString());
                }
                p.releaseBlocks();
            }
        } catch (Exception e) {
            done.onFailure(e);
        }
    }

    /** Order-preserving row sink; only the single producer-loop consumer appends, so a plain list suffices. */
    private static final class OrderCapturingSink {
        private final List<String> lines = new ArrayList<>();
    }

    /**
     * Evidence-first repro for the {@code esql_external_io} segmentator-saturation hazard.
     * Faithfully mirrors the post-#153074 two-pool
     * wiring: segmentators <em>and</em> their one-shot parser tasks share a single bounded pool of size
     * {@code K} (the production {@code esql_external_io} pool), while the consumer drains run on a
     * <strong>separate</strong> pool (the production {@code esql_worker} producer-loop drivers).
     * <p>
     * With {@code F >= K} concurrently-open streaming reads over content large enough that each segmentator
     * stays alive across many chunks, every pool thread could be pinned by a segmentator that is itself
     * blocked — on {@code chunkQueue.put}, {@code dispatchPermits.acquire}, or {@code bufferPool.take} —
     * waiting for a parser task to drain its per-iterator queues. Those parser tasks are queued behind
     * the segmentators on the same pool and would never get a thread; the off-pool consumers would then wait
     * forever for pages that never arrive — a producer-side thread-footprint deadlock, independent of the
     * #153074 drain-side fix.
     * <p>
     * The {@link StreamingSegmentatorAdmission} gate closes it: sized to {@code poolSize - 1} here, it lets at
     * most {@code K - 1} segmentators occupy the pool at once, keeping a thread free for parser tasks; the
     * remaining segmentators are queued in the controller (holding no pool thread) and dispatched as running
     * ones finish. The test drives {@code F == K} readers with large per-file content and asserts every read
     * drains within a generous deadline. Without the admission gate this hangs (caught by the deadline, not an
     * infinite suite stall — {@code shutdownNow} in the finally unwinds any parked threads); a
     * {@code sharedIoPool}-sized admission proves the fix restores liveness.
     */
    public void testConcurrentSegmentatorsSaturatingSharedPoolDoNotDeadlock() throws Exception {
        int sharedPoolSize = 4;
        int fileCount = sharedPoolSize; // F == K: enough segmentators to pin every shared-pool thread
        int parsingParallelism = 4;
        int lineCount = 20_000; // large enough that each segmentator loops across hundreds of chunks
        int chunkSize = 128;    // tiny chunks force the segmentator to stay alive and keep dispatching
        byte[] contentBytes = buildContent(lineCount).getBytes(StandardCharsets.UTF_8);

        // Segmentators + parser tasks share this bounded pool (production: esql_external_io).
        ExecutorService sharedIoPool = Executors.newFixedThreadPool(sharedPoolSize);
        // Consumer drains run here (production: esql_worker producer-loop drivers), one per reader.
        ExecutorService drainPool = Executors.newFixedThreadPool(fileCount);
        // Cap concurrent segmentators one below the pool size so a thread always remains for parser tasks.
        StreamingSegmentatorAdmission admission = new StreamingSegmentatorAdmission(sharedPoolSize - 1);
        List<CloseableIterator<Page>> iterators = new ArrayList<>();
        try {
            for (int f = 0; f < fileCount; f++) {
                LineFormatReader reader = new LineFormatReader(chunkSize);
                iterators.add(
                    StreamingParallelParsingCoordinator.parallelRead(
                        reader,
                        new ByteArrayInputStream(contentBytes),
                        null,
                        List.of("line"),
                        50,
                        parsingParallelism,
                        sharedIoPool,
                        ErrorPolicy.STRICT,
                        null,
                        0L,
                        SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                        null,
                        -1L,
                        StripeColumnScope.PROJECTED,
                        FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                        StreamingParallelParsingCoordinator.WarningSinks.NONE,
                        admission,
                        NoopCircuitBreaker.INSTANCE,
                        ExternalReadCounters.NOOP,
                        null
                    )
                );
            }

            CountDownLatch done = new CountDownLatch(fileCount);
            List<Throwable> failures = new CopyOnWriteArrayList<>();
            AtomicInteger totalRows = new AtomicInteger();
            for (CloseableIterator<Page> it : iterators) {
                drainPool.execute(() -> {
                    try {
                        int rows = 0;
                        while (it.hasNext()) {
                            Page page = it.next();
                            rows += page.getPositionCount();
                            page.releaseBlocks();
                        }
                        totalRows.addAndGet(rows);
                    } catch (Throwable t) {
                        failures.add(t);
                    } finally {
                        done.countDown();
                    }
                });
            }

            boolean completed = done.await(30, TimeUnit.SECONDS);
            assertTrue(
                "F("
                    + fileCount
                    + ") concurrent streaming segmentators on a shared pool of size "
                    + sharedPoolSize
                    + " never drained: their parser tasks starved. The admission gate ("
                    + admission.maxConcurrentSegmentators()
                    + " concurrent segmentators) must keep a pool thread free for parsers "
                    + "(regression of the admission-gate fix).",
                completed
            );
            assertTrue("no drain thread should have failed: " + failures, failures.isEmpty());
            assertEquals("every reader must deliver all rows", fileCount * lineCount, totalRows.get());
        } finally {
            for (CloseableIterator<Page> it : iterators) {
                try {
                    it.close();
                } catch (IOException ignored) {}
            }
            drainPool.shutdownNow();
            sharedIoPool.shutdownNow();
        }
    }

    /**
     * Production cap {@code maxConcurrentSegmentators=1} on a 2-thread pool, p=2, with the
     * non-segmentator thread pinned so parser tasks never run. Inline parse on the segmentator must
     * still drain. If this starves later, raise the cap and the pool together; do not drop the cap.
     * Do not use {@link StreamingSegmentatorAdmission#unbounded()}.
     */
    public void testPinnedParserThreadStillDrainsWithProductionCap() throws Exception {
        int lineCount = 400;
        int chunkSize = 64;
        byte[] contentBytes = buildContent(lineCount).getBytes(StandardCharsets.UTF_8);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch releasePin = new CountDownLatch(1);
        try {
            pinOnePoolThread(pool, releasePin);
            StreamingSegmentatorAdmission admission = new StreamingSegmentatorAdmission(1);
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(chunkSize),
                new ByteArrayInputStream(contentBytes),
                null,
                List.of("line"),
                50,
                2,
                pool,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                admission,
                NoopCircuitBreaker.INSTANCE,
                ExternalReadCounters.NOOP,
                null
            );
            List<String> lines = collectLinesTimed(it, 30, TimeUnit.SECONDS);
            assertEquals(lineCount, lines.size());
        } finally {
            releasePin.countDown();
            pool.shutdownNow();
        }
    }

    /**
     * Grow-buffer dispatch must inline the FIFO head the same way pooled chunks do, so a pinned
     * parser thread cannot stall the segmentator in the grow path.
     */
    public void testGrowBufferDispatchInlinesWhenParserPinned() throws Exception {
        String longRecord = "x".repeat(200) + "\n";
        String content = longRecord + buildContent(80);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch releasePin = new CountDownLatch(1);
        try {
            pinOnePoolThread(pool, releasePin);
            StreamingSegmentatorAdmission admission = new StreamingSegmentatorAdmission(1);
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(64),
                new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)),
                null,
                List.of("line"),
                50,
                2,
                pool,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                admission,
                NoopCircuitBreaker.INSTANCE,
                ExternalReadCounters.NOOP,
                null
            );
            List<String> lines = collectLinesTimed(it, 30, TimeUnit.SECONDS);
            assertEquals(81, lines.size());
            assertTrue(lines.get(0).startsWith("xxx"));
        } finally {
            releasePin.countDown();
            pool.shutdownNow();
        }
    }

    /**
     * {@code close()} during inline parse must not hang: the segmentator observes {@code closed}
     * and the close drain wakes any permit wait.
     */
    public void testCloseDuringInlineParseDoesNotHang() throws Exception {
        byte[] contentBytes = buildContent(800).getBytes(StandardCharsets.UTF_8);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch releasePin = new CountDownLatch(1);
        try {
            pinOnePoolThread(pool, releasePin);
            StreamingSegmentatorAdmission admission = new StreamingSegmentatorAdmission(1);
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(64),
                new ByteArrayInputStream(contentBytes),
                null,
                List.of("line"),
                50,
                2,
                pool,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                admission,
                NoopCircuitBreaker.INSTANCE,
                ExternalReadCounters.NOOP,
                null
            );
            StreamingParallelParsingCoordinator.StreamingParallelIterator streaming =
                (StreamingParallelParsingCoordinator.StreamingParallelIterator) it;
            // Pin + inline steals queued chunks; permits stay held until the consumer takes POISON.
            // The next dispatch then parks on acquire — close must wake that wait.
            assertBusy(() -> assertTrue(streaming.isSegmentatorParkedOnDispatchPermits()), 5, TimeUnit.SECONDS);
            CountDownLatch closed = new CountDownLatch(1);
            AtomicReference<Exception> closeFailure = new AtomicReference<>();
            Thread closer = new Thread(() -> {
                try {
                    it.close();
                } catch (Exception e) {
                    closeFailure.set(e);
                } finally {
                    closed.countDown();
                }
            });
            closer.start();
            assertTrue("close during inline must return", closed.await(10, TimeUnit.SECONDS));
            assertNull(closeFailure.get());
        } finally {
            releasePin.countDown();
            pool.shutdownNow();
        }
    }

    /**
     * {@code firstError} observed in the dispatch offer loop must stop further dispatch rather than
     * spin, even when the segmentator is inlining because the parser thread is pinned.
     */
    public void testFirstErrorStopsOfferLoopDuringInline() throws Exception {
        byte[] contentBytes = buildContent(200).getBytes(StandardCharsets.UTF_8);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch releasePin = new CountDownLatch(1);
        try {
            pinOnePoolThread(pool, releasePin);
            StreamingSegmentatorAdmission admission = new StreamingSegmentatorAdmission(1);
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                new FailingFormatReader(1, 64),
                new ByteArrayInputStream(contentBytes),
                null,
                List.of("line"),
                50,
                2,
                pool,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                admission,
                NoopCircuitBreaker.INSTANCE,
                ExternalReadCounters.NOOP,
                null
            );
            StreamingParallelParsingCoordinator.StreamingParallelIterator streaming =
                (StreamingParallelParsingCoordinator.StreamingParallelIterator) it;
            RuntimeException ex = expectThrows(RuntimeException.class, () -> {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            });
            assertThat(ex.getMessage(), Matchers.containsString("injected"));
            assertBusy(
                () -> assertFalse(
                    "firstError must wake dispatchPermits.acquire without waiting for close",
                    streaming.isSegmentatorParkedOnDispatchPermits()
                )
            );
            it.close();
        } finally {
            releasePin.countDown();
            pool.shutdownNow();
        }
    }

    /**
     * Two parsers hold the first two pooled buffers; the third fill waits for that so the pool is
     * empty at the fourth take. That take inlines the queued chunk in {@code takeOrAllocateBuffer};
     * a parse error there must not recycle the buffer into another upstream read.
     * Parallelism {@code 2} (pool size 3) on a 3-thread pool: segmentator plus two holding parsers.
     */
    public void testInlineParseErrorDoesNotReadAfterRecycledBuffer() throws Exception {
        byte[] contentBytes = buildContent(200).getBytes(StandardCharsets.UTF_8);
        AtomicBoolean parseFailed = new AtomicBoolean();
        AtomicInteger readsAfterParseFail = new AtomicInteger();
        AtomicInteger parseCalls = new AtomicInteger();
        AtomicInteger upstreamReads = new AtomicInteger();
        CountDownLatch twoHolding = new CountDownLatch(2);
        CountDownLatch releaseHold = new CountDownLatch(1);
        InputStream stream = new FilterInputStream(new ByteArrayInputStream(contentBytes)) {
            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                if (parseFailed.get()) {
                    readsAfterParseFail.incrementAndGet();
                }
                int n = upstreamReads.getAndIncrement();
                if (n == 2) {
                    try {
                        if (twoHolding.await(30, TimeUnit.SECONDS) == false) {
                            throw new IOException("parsers did not hold buffers before the third fill");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                }
                return super.read(b, off, len);
            }
        };
        ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            StreamingSegmentatorAdmission admission = new StreamingSegmentatorAdmission(1);
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(new FailingFormatReader(Integer.MAX_VALUE, 64) {
                @Override
                public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
                    int n = parseCalls.getAndIncrement();
                    if (n >= 2) {
                        parseFailed.set(true);
                        throw new IOException("injected failure after held parsers");
                    }
                    twoHolding.countDown();
                    try {
                        if (releaseHold.await(30, TimeUnit.SECONDS) == false) {
                            throw new IOException("parser hold timed out");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                    return super.read(object, context);
                }
            },
                stream,
                null,
                List.of("line"),
                50,
                2,
                pool,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                admission,
                NoopCircuitBreaker.INSTANCE,
                ExternalReadCounters.NOOP,
                null
            );
            Exception ex = expectThrows(Exception.class, () -> {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            });
            assertThat(ex.getMessage(), Matchers.containsString("injected"));
            assertEquals("segmentator must not read after inline parse failure recycled the buffer", 0, readsAfterParseFail.get());
            it.close();
        } finally {
            releaseHold.countDown();
            pool.shutdownNow();
        }
    }

    /**
     * EOF with a mix of inlined chunks and pool parsers: one segmentator, one free parser thread
     * (production cap 1 on a 2-thread pool, nothing pinned).
     */
    public void testEofWithMixedInlineAndPoolParsers() throws Exception {
        int lineCount = 300;
        byte[] contentBytes = buildContent(lineCount).getBytes(StandardCharsets.UTF_8);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            StreamingSegmentatorAdmission admission = new StreamingSegmentatorAdmission(1);
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(64),
                new ByteArrayInputStream(contentBytes),
                null,
                List.of("line"),
                50,
                2,
                pool,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                admission,
                NoopCircuitBreaker.INSTANCE,
                ExternalReadCounters.NOOP,
                null
            );
            assertEquals(lineCount, collectLinesTimed(it, 30, TimeUnit.SECONDS).size());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Parser tasks held until after the segmentator has inlined their chunks must empty-poll without
     * double-parsing or leaking outstanding counts.
     */
    public void testOrphanEmptyPollAfterInlineSteal() throws Exception {
        int lineCount = 120;
        byte[] contentBytes = buildContent(lineCount).getBytes(StandardCharsets.UTF_8);
        AtomicInteger submitted = new AtomicInteger();
        List<Runnable> heldParsers = new CopyOnWriteArrayList<>();
        ExecutorService io = Executors.newSingleThreadExecutor();
        Executor exec = r -> {
            if (submitted.getAndIncrement() == 0) {
                io.execute(r);
            } else {
                heldParsers.add(r);
            }
        };
        try {
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(64),
                new ByteArrayInputStream(contentBytes),
                null,
                List.of("line"),
                50,
                2,
                exec,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                new StreamingSegmentatorAdmission(1),
                NoopCircuitBreaker.INSTANCE,
                ExternalReadCounters.NOOP,
                null
            );
            assertEquals(lineCount, collectLinesTimed(it, 30, TimeUnit.SECONDS).size());
            for (Runnable parser : heldParsers) {
                parser.run();
            }
        } finally {
            io.shutdownNow();
        }
    }

    /**
     * Non-strict {@code RecordTooLargeException} used to skip leftover inline drain (it lived after
     * the fill loop, inside {@code try}). Queued chunks then never got POISON and the consumer hung
     * when the parser thread was pinned. Drain now runs in {@code finally}.
     */
    public void testLenientCapHitInlinesLeftoverChunksWhenParserPinned() throws Exception {
        int leadingRecords = 80;
        int maxRecordBytes = 4096;
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < leadingRecords; i++) {
            sb.append("rec-").append(String.format(Locale.ROOT, "%04d", i)).append('\n');
        }
        sb.append('"').append("x".repeat(8 * 1024));
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch releasePin = new CountDownLatch(1);
        try {
            pinOnePoolThread(pool, releasePin);
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                new QuoteAwareLineFormatReader(64),
                new ByteArrayInputStream(bytes),
                null,
                List.of("line"),
                50,
                2,
                pool,
                ErrorPolicy.LENIENT,
                null,
                0L,
                maxRecordBytes,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                new StreamingSegmentatorAdmission(1),
                NoopCircuitBreaker.INSTANCE,
                ExternalReadCounters.NOOP,
                null
            );
            List<String> got = collectLinesTimed(it, 30, TimeUnit.SECONDS);
            assertEquals("non-strict cap-hit must still deliver prefix records with a pinned parser", leadingRecords, got.size());
        } finally {
            releasePin.countDown();
            pool.shutdownNow();
        }
    }

    private void pinOnePoolThread(ExecutorService pool, CountDownLatch releasePin) throws InterruptedException {
        CountDownLatch pinned = new CountDownLatch(1);
        pool.execute(() -> {
            pinned.countDown();
            try {
                releasePin.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertTrue("failed to pin the non-segmentator pool thread", pinned.await(5, TimeUnit.SECONDS));
    }

    /**
     * A rejected breaker charge in {@code takeOrAllocateBuffer} must not leave {@code buffersAllocated}
     * inflated. If the counter exceeds the number of successful charges, {@code close()} refunds more
     * than was taken — driving the breaker's {@code used} negative and removing protection for the
     * next request. Fix: claim the slot atomically and roll it back on the exception path.
     */
    public void testBreakerChargeIsRefundedExactlyOnRejection() throws Exception {
        int chunkSize = 64;
        // Trip on the very first allocation so the rejection path is always exercised. The @After
        // allBreakersMemoryReleased() assertion then verifies that close() leaves used == 0.
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(0));

        // Enough content to trigger multiple buffer allocations from the segmentator.
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 30; i++) {
            sb.append("line-").append(i).append('\n');
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(chunkSize);
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                new ByteArrayInputStream(bytes),
                null,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                breaker,
                ExternalReadCounters.NOOP,
                null
            );
            expectThrows(CircuitBreakingException.class, () -> {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            });
            it.close();
        } finally {
            executor.shutdownNow();
        }
        assertEquals("breaker net bytes must be 0 after close; a negative value means close() over-refunded", 0L, breaker.getUsed());
    }

    /**
     * Extra pooled buffers {@code tryAdmit}; a refuse is pool-full so the stream stays on the
     * one-buffer floor and still completes. Peak occupancy is the floor, not {@code parallelism+1}
     * buffers. Close refunds the floor {@code add}.
     */
    public void testExtraBufferTryAdmitRefuseStaysOnFloor() throws Exception {
        int chunkSize = 64;
        PeakTrackingBudget budget = new PeakTrackingBudget(chunkSize);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 80; i++) {
            sb.append("line-").append(i).append('\n');
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch releasePin = new CountDownLatch(1);
        try {
            pinOnePoolThread(executor, releasePin);
            LineFormatReader reader = new LineFormatReader(chunkSize);
            CloseableIterator<Page> it = parallelReadWithBudget(reader, bytes, 2, executor, budget);
            List<String> lines = collectLinesTimed(it, 10, TimeUnit.SECONDS);
            assertEquals(80, lines.size());
            assertTrue("segmentator must tryAdmit an extra and be refused", budget.tryAdmitRefused() > 0);
            assertEquals("floor is one ungated add", 1, budget.addCount());
            assertEquals("refused extras must not grow past the one-buffer floor", (long) chunkSize, budget.peak());
            assertEquals("close must refund the floor add", 0L, budget.used());
        } finally {
            releasePin.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * When the cap has room, extra pooled buffers take a {@code tryAdmit} hold rather than
     * staying on the floor forever.
     */
    public void testExtraBufferTryAdmitSucceedsWhenCapHasRoom() throws Exception {
        int chunkSize = 64;
        PeakTrackingBudget budget = new PeakTrackingBudget(4L * chunkSize);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 80; i++) {
            sb.append("line-").append(i).append('\n');
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(chunkSize);
            CloseableIterator<Page> it = parallelReadWithBudget(reader, bytes, 2, executor, budget);
            List<String> lines = collectLines(it);
            assertEquals(80, lines.size());
            assertEquals("floor is still one ungated add", 1, budget.addCount());
            assertTrue("extras must tryAdmit when the cap has room", budget.tryAdmitGranted() > 0);
            assertTrue("peak includes extra buffers", budget.peak() > chunkSize);
            assertEquals(0L, budget.used());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * A record larger than the chunk size force-adds the grow array. Close refunds both the floor
     * pool buffer and the grow charge.
     */
    public void testGrowBufferForceAddsThenRefunds() throws Exception {
        int chunkSize = 64;
        PeakTrackingBudget budget = new PeakTrackingBudget(chunkSize);
        String longLine = "x".repeat(180) + "\ntrailing\n";
        byte[] bytes = longLine.getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(chunkSize);
            CloseableIterator<Page> it = parallelReadWithBudget(reader, bytes, 2, executor, budget);
            try (it) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
            assertTrue("grow must forceAdd above the floor, peak=" + budget.peak(), budget.peak() > chunkSize);
            assertTrue("floor add plus at least one grow add", budget.addCount() >= 2);
            assertEquals("grow is add, not tryAdmit", 0, budget.tryAdmitGranted());
            assertEquals("close must refund floor and grow", 0L, budget.used());
        } finally {
            executor.shutdownNow();
        }
    }

    private static CloseableIterator<Page> parallelReadWithBudget(
        LineFormatReader reader,
        byte[] bytes,
        int parallelism,
        Executor executor,
        NodeByteBudget budget
    ) throws IOException {
        return StreamingParallelParsingCoordinator.parallelRead(
            reader,
            () -> new ByteArrayInputStream(bytes),
            null,
            List.of("line"),
            50,
            parallelism,
            executor,
            ErrorPolicy.STRICT,
            null,
            0L,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            null,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            StreamingParallelParsingCoordinator.WarningSinks.NONE,
            StreamingSegmentatorAdmission.unbounded(),
            new NoopCircuitBreaker("streaming-parse-test"),
            ExternalReadCounters.NOOP,
            null,
            null,
            budget
        );
    }

    /**
     * Forwards to {@link NodeByteBudgetService} and records peak {@link NodeByteBudget#used()}
     * across add/tryAdmit/release, so tests can see a grow {@code add} that is refunded before
     * the consumer drains.
     */
    private static final class PeakTrackingBudget implements NodeByteBudget {
        private final NodeByteBudgetService inner;
        private final AtomicLong peak = new AtomicLong();
        private final AtomicInteger addCount = new AtomicInteger();
        private final AtomicInteger tryAdmitGranted = new AtomicInteger();
        private final AtomicInteger tryAdmitRefused = new AtomicInteger();

        PeakTrackingBudget(long limit) {
            this.inner = new NodeByteBudgetService(limit);
        }

        private void record() {
            peak.accumulateAndGet(inner.used(), Math::max);
        }

        long peak() {
            return peak.get();
        }

        int addCount() {
            return addCount.get();
        }

        int tryAdmitGranted() {
            return tryAdmitGranted.get();
        }

        int tryAdmitRefused() {
            return tryAdmitRefused.get();
        }

        @Override
        public Hold tryAdmit(long bytes) {
            Hold hold = inner.tryAdmit(bytes);
            if (hold == null) {
                tryAdmitRefused.incrementAndGet();
            } else {
                tryAdmitGranted.incrementAndGet();
            }
            record();
            return wrap(hold);
        }

        @Override
        public SubscribableListener<Hold> admitAsync(
            long bytes,
            RowGroupIo lease,
            BooleanSupplier cancelSignal,
            Executor executor,
            UntrackedWait untrackedWait
        ) {
            SubscribableListener<Hold> out = new SubscribableListener<>();
            inner.admitAsync(bytes, lease, cancelSignal, executor, untrackedWait).addListener(ActionListener.wrap(hold -> {
                record();
                out.onResponse(wrap(hold));
            }, e -> {
                record();
                out.onFailure(e);
            }));
            return out;
        }

        @Override
        public void add(long bytes, RowGroupIo lease) {
            addCount.incrementAndGet();
            inner.add(bytes, lease);
            record();
        }

        @Override
        public void release(long bytes, RowGroupIo lease) {
            inner.release(bytes, lease);
            record();
        }

        @Override
        public void clearOwner(RowGroupIo lease) {
            inner.clearOwner(lease);
        }

        @Override
        public RowGroupIo overshootOwner() {
            return inner.overshootOwner();
        }

        @Override
        public long used() {
            return inner.used();
        }

        @Override
        public long limit() {
            return inner.limit();
        }

        @Override
        public long untracked() {
            return inner.untracked();
        }

        @Override
        public void wakeWaiters() {
            inner.wakeWaiters();
        }

        private Hold wrap(Hold hold) {
            if (hold == null) {
                return null;
            }
            return new Hold() {
                @Override
                public long bytes() {
                    return hold.bytes();
                }

                @Override
                public long remaining() {
                    return hold.remaining();
                }

                @Override
                public RowGroupIo lease() {
                    return hold.lease();
                }

                @Override
                public boolean isOvershoot() {
                    return hold.isOvershoot();
                }

                @Override
                public void drop(long bytes) {
                    hold.drop(bytes);
                    record();
                }

                @Override
                public void grow(long bytes) {
                    hold.grow(bytes);
                    record();
                }

                @Override
                public void close() {
                    hold.close();
                    record();
                }
            };
        }
    }

    /**
     * {@code close()} must be safe to call concurrently: no caller throws, and the breaker ends
     * balanced rather than over-refunded.
     * <p>
     * Note this asserts the <em>property</em>, not the mechanism. The refund reads its tally with
     * {@code buffersAllocated.getAndSet(0)}, so only one caller can ever observe a non-zero value —
     * that alone makes a double refund impossible, and this test still passes if the {@code closed}
     * CAS in {@code close()} is downgraded to a check-then-act (verified by reverting it). The CAS
     * earns its keep by keeping the <em>rest</em> of the close body (queue drain, stream release,
     * stats poisoning) single-shot; that is not what this test pins down.
     */
    public void testConcurrentCloseDoesNotDoubleRefund() throws Exception {
        int chunkSize = 64;
        // Generous enough never to trip: this test is about the refund path, not the charge path.
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));

        String content = buildContent(10);
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(chunkSize);
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                new ByteArrayInputStream(bytes),
                null,
                List.of("line"),
                50,
                2,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                breaker,
                ExternalReadCounters.NOOP,
                null
            );
            while (it.hasNext()) {
                it.next().releaseBlocks();
            }

            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(2);
            List<Throwable> errors = new CopyOnWriteArrayList<>();
            for (int i = 0; i < 2; i++) {
                executor.execute(() -> {
                    try {
                        start.await();
                        it.close();
                    } catch (Throwable t) {
                        // Throwable, not Exception: an over-refund makes LimitedBreaker's
                        // addWithoutBreaking throw AssertionError, which must be reported here
                        // rather than silently escaping to the executor's uncaught handler.
                        errors.add(t);
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            assertTrue("concurrent closers did not finish in time", done.await(10, TimeUnit.SECONDS));
            assertTrue("close() must not throw: " + errors, errors.isEmpty());
        } finally {
            executor.shutdownNow();
        }
        assertEquals("concurrent close must not double-refund the breaker", 0L, breaker.getUsed());
    }

    /**
     * Tiny known objects must not reserve {@code minimumSegmentSize} (this test's 4 MiB ceiling) per pooled fill
     * buffer. Peak charge is the object size times the pool depth ({@code parallelism + 1}).
     */
    public void testTinyKnownObjectFillClampsBelowMinimumSegmentSize() throws Exception {
        int requested = 4 * 1024 * 1024;
        int parallelism = 2;
        byte[] payload = repeatingLines(5 * 1024);
        StorageObject object = new KnownLengthBytesObject(payload, payload.length);
        PeakTrackingBreaker breaker = new PeakTrackingBreaker();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            drainParallelRead(new LineFormatReader(requested), new ByteArrayInputStream(payload), object, breaker, executor, parallelism);
            assertEquals(payload.length, StreamingParallelParsingCoordinator.streamingFillHint(object));
            assertThat(breaker.peakUsed(), Matchers.greaterThan(0L));
            assertThat(breaker.peakUsed(), Matchers.lessThanOrEqualTo((long) payload.length * (parallelism + 1)));
            assertThat(breaker.peakUsed(), Matchers.lessThan((long) requested));
        } finally {
            executor.shutdownNow();
        }
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * Gzip wrappers leave {@code knownLength()} as {@code READ_TO_END}. Fill still clamps to the
     * compressed delegate size, not the 4 MiB ceiling this test requests.
     */
    public void testGzipFillClampsToCompressedHint() throws Exception {
        int requested = 4 * 1024 * 1024;
        int parallelism = 2;
        byte[] original = repeatingLines(32 * 1024);
        byte[] compressed = gzipBytes(original);
        assertThat((long) compressed.length, Matchers.lessThan((long) requested));
        StorageObject raw = new KnownLengthBytesObject(compressed, compressed.length);
        DecompressingStorageObject decompressing = new DecompressingStorageObject(raw, new GzipDecompressionCodec());
        assertEquals(StorageObject.READ_TO_END, decompressing.knownLength());
        assertEquals(compressed.length, decompressing.delegateKnownLength());
        PeakTrackingBreaker breaker = new PeakTrackingBreaker();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (InputStream stream = decompressing.newStream()) {
            drainParallelRead(new LineFormatReader(requested), stream, decompressing, breaker, executor, parallelism);
            assertEquals(compressed.length, StreamingParallelParsingCoordinator.streamingFillHint(decompressing));
            assertThat(breaker.peakUsed(), Matchers.greaterThan(0L));
            assertThat(
                breaker.peakUsed(),
                Matchers.lessThanOrEqualTo(HeapFootprint.byteArrayBytes(compressed.length) * (parallelism + 1) + LINE_SCHEMA_BYTES)
            );
            assertThat(breaker.peakUsed(), Matchers.lessThan((long) requested));
        } finally {
            executor.shutdownNow();
        }
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * Gzip fill clamps to the compressed listing size. A false EOF after an exact-size fill would
     * drop the decompressed tail of a tiny single-member object. Guards the coordinator fill/EOF
     * path, not gzip member concat ({@code GzipDecompressionCodecTests}).
     */
    public void testTinyGzipClampedFillDoesNotDropTrailingRecords() throws Exception {
        int requested = 4 * 1024 * 1024;
        int parallelism = 2;
        byte[] original = repeatingLines(8 * 1024);
        int expectedLines = 0;
        for (byte b : original) {
            if (b == '\n') {
                expectedLines++;
            }
        }
        byte[] compressed = gzipBytes(original);
        assertThat("fixture is the tiny-object clamp case", (long) compressed.length, Matchers.lessThan(64L * 1024));
        assertThat(
            "HTTP-like cap must actually short-read the compressed member",
            (long) compressed.length,
            Matchers.greaterThan((long) HttpLikeKnownLengthBytesObject.MAX_READ)
        );
        StorageObject raw = new HttpLikeKnownLengthBytesObject(compressed, compressed.length);
        DecompressingStorageObject decompressing = new DecompressingStorageObject(raw, new GzipDecompressionCodec());
        assertEquals(compressed.length, StreamingParallelParsingCoordinator.streamingFillHint(decompressing));
        assertThat((long) original.length, Matchers.greaterThan((long) compressed.length));
        PeakTrackingBreaker breaker = new PeakTrackingBreaker();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<String> lines;
        try (InputStream stream = decompressing.newStream()) {
            lines = collectLinesTimed(
                StreamingParallelParsingCoordinator.parallelRead(
                    new LineFormatReader(requested),
                    stream,
                    decompressing,
                    List.of("line"),
                    50,
                    parallelism,
                    executor,
                    ErrorPolicy.STRICT,
                    null,
                    0L,
                    SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                    null,
                    -1L,
                    StripeColumnScope.PROJECTED,
                    FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                    StreamingParallelParsingCoordinator.WarningSinks.NONE,
                    StreamingSegmentatorAdmission.unbounded(),
                    breaker,
                    ExternalReadCounters.NOOP,
                    null
                ),
                30,
                TimeUnit.SECONDS
            );
        } finally {
            executor.shutdownNow();
        }
        assertEquals("clamped gzip fill must not drop the decompressed tail", expectedLines, lines.size());
        assertEquals("line-" + (expectedLines - 1), lines.getLast());
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * Unknown object length keeps the format fill size (this test requests 4 MiB). Regression against clamping
     * every streaming read to the payload that happens to fit in the first chunk.
     */
    public void testUnknownLengthKeepsMinimumSegmentSize() throws Exception {
        int requested = 4 * 1024 * 1024;
        int parallelism = 2;
        byte[] payload = repeatingLines(5 * 1024);
        StorageObject object = new KnownLengthBytesObject(payload, StorageObject.READ_TO_END);
        PeakTrackingBreaker breaker = new PeakTrackingBreaker();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            drainParallelRead(new LineFormatReader(requested), new ByteArrayInputStream(payload), object, breaker, executor, parallelism);
            assertEquals(StorageObject.READ_TO_END, StreamingParallelParsingCoordinator.streamingFillHint(object));
            // Lazy pool: one 4 MiB fill today. Bound the pool depth, not a single alloc, in case
            // takeOrAllocateBuffer starts pre-filling.
            assertThat(breaker.peakUsed(), Matchers.greaterThanOrEqualTo((long) requested));
            assertThat(breaker.peakUsed(), Matchers.lessThanOrEqualTo((long) requested * (parallelism + 1)));
        } finally {
            executor.shutdownNow();
        }
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * Filling a buffer exactly used to look like more data follows ({@code bytesRead == buf.length}),
     * so the only chunk went out with {@code last=false}. Warm COUNT(*) then treated the harvest as
     * PARTIAL_CHUNK and re-scanned. Peek-after-full-buffer marks EOF so {@code statsFileFinal} is true.
     */
    public void testExactFillMarksChunkFileFinal() throws Exception {
        int chunkSize = 64;
        String line = "x".repeat(31) + "\n";
        byte[] content = line.repeat(2).getBytes(StandardCharsets.UTF_8);
        assertEquals(chunkSize, content.length);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(chunkSize);
            List<String> lines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    new ByteArrayInputStream(content),
                    List.of("line"),
                    50,
                    4,
                    executor,
                    ErrorPolicy.STRICT
                )
            );
            assertEquals(List.of(line.trim(), line.trim()), lines);
            List<FormatReadContext> seen;
            synchronized (reader.seenContexts) {
                seen = new ArrayList<>(reader.seenContexts);
            }
            assertEquals(1, seen.size());
            assertTrue("exact-fill EOF must mark the chunk file-final", seen.get(0).statsFileFinal());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Two exact fills: the first chunk carries a peeked leftover into the second, and only the
     * second chunk is file-final.
     */
    public void testExactMultiChunkFillMarksOnlyLastFileFinal() throws Exception {
        int chunkSize = 64;
        String line = "x".repeat(31) + "\n";
        byte[] content = line.repeat(4).getBytes(StandardCharsets.UTF_8);
        assertEquals(128, content.length);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(chunkSize);
            List<String> lines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    new ByteArrayInputStream(content),
                    List.of("line"),
                    50,
                    4,
                    executor,
                    ErrorPolicy.STRICT
                )
            );
            assertEquals(4, lines.size());
            List<FormatReadContext> seen;
            synchronized (reader.seenContexts) {
                seen = new ArrayList<>(reader.seenContexts);
            }
            assertEquals(2, seen.size());
            long fileFinal = seen.stream().filter(FormatReadContext::statsFileFinal).count();
            assertEquals("exactly one chunk reaches EOF", 1, fileFinal);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Exact-fill peek is one extra single-byte {@code read()} that returns {@code -1}. Not an extra
     * bulk GET past the payload.
     */
    public void testExactFillPeekIsOneEofRead() throws Exception {
        int chunkSize = 64;
        String line = "x".repeat(31) + "\n";
        byte[] content = line.repeat(2).getBytes(StandardCharsets.UTF_8);
        assertEquals(chunkSize, content.length);
        ReadCallCountingStream counting = new ReadCallCountingStream(new ByteArrayInputStream(content));

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            LineFormatReader reader = new LineFormatReader(chunkSize);
            List<String> lines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(reader, counting, List.of("line"), 50, 4, executor, ErrorPolicy.STRICT)
            );
            assertEquals(List.of(line.trim(), line.trim()), lines);
        } finally {
            executor.shutdownNow();
        }
        assertEquals("exact-fill peek is one extra single-byte read", 1, counting.singleByteReads);
        assertEquals(-1, counting.lastSingleByte);
        assertEquals("bulk reads must not exceed the payload", content.length, counting.bytesRead);
    }

    /**
     * Gzip peek is on the decompressed inflater, not a new range GET. Raw compressed bytes consumed
     * equal the compressed length; peek must not extra-read the raw GET.
     */
    public void testGzipPeekDoesNotExtraReadRawGet() throws Exception {
        int requested = 4 * 1024 * 1024;
        int parallelism = 2;
        StringBuilder sb = new StringBuilder();
        while (sb.length() < 200_000) {
            sb.append(randomAlphaOfLength(60)).append('\n');
        }
        byte[] original = sb.toString().getBytes(StandardCharsets.UTF_8);
        int expectedLines = 0;
        for (byte b : original) {
            if (b == '\n') {
                expectedLines++;
            }
        }
        byte[] compressed = gzipBytes(original);
        assertThat(
            "fixture must exceed gzip's 64 KiB raw inflater so a premature peek cannot already have EOF'd the GET",
            (long) compressed.length,
            Matchers.greaterThan(64L * 1024)
        );
        CountingKnownLengthBytesObject raw = new CountingKnownLengthBytesObject(compressed);
        DecompressingStorageObject decompressing = new DecompressingStorageObject(raw, new GzipDecompressionCodec());
        PeakTrackingBreaker breaker = new PeakTrackingBreaker();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        long rows = 0;
        try (
            InputStream stream = decompressing.newStream();
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                new LineFormatReader(requested),
                stream,
                decompressing,
                List.of("line"),
                50,
                parallelism,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                breaker,
                ExternalReadCounters.NOOP,
                null
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        } finally {
            executor.shutdownNow();
        }
        assertEquals(expectedLines, rows);
        assertEquals("gzip peek must not open a second raw GET", 1, raw.opens.size());
        assertEquals("peek must not pull extra compressed bytes", compressed.length, raw.opens.get(0).bytesRead);
    }

    private static String buildContent(int lineCount) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < lineCount; i++) {
            sb.append("line-").append(String.format(Locale.ROOT, "%04d", i)).append('\n');
        }
        return sb.toString();
    }

    private static List<String> collectLines(CloseableIterator<Page> iterator) throws IOException {
        List<String> lines = new ArrayList<>();
        try (iterator) {
            BytesRef scratch = new BytesRef();
            while (iterator.hasNext()) {
                Page page = iterator.next();
                BytesRefBlock block = page.<BytesRefBlock>getBlock(0);
                for (int i = 0; i < block.getPositionCount(); i++) {
                    lines.add(block.getBytesRef(i, scratch).utf8ToString());
                }
                page.releaseBlocks();
            }
        }
        return lines;
    }

    private static List<String> drainLinesViaTryAdvanceOrPark(CloseableIterator<Page> iterator) throws Exception {
        return drainLinesViaTryAdvanceOrPark(iterator, null);
    }

    /**
     * Production drain: {@code waitForReady} then {@link ExternalSourceDrainUtils#tryAdvanceOrPark}.
     * Does not call {@code hasNext}. Does not close {@code iterator}. {@code onPark} runs on the
     * consumer thread when the drain parks on either wait, with the iterator's chunk cursor after
     * POISON skips. {@code waitForReady} can skip a POISON and park at the next chunk.
     */
    private static List<String> drainLinesViaTryAdvanceOrPark(CloseableIterator<Page> iterator, @Nullable IntConsumer onPark)
        throws Exception {
        List<String> lines = new ArrayList<>();
        BytesRef scratch = new BytesRef();
        while (true) {
            awaitReady(iterator, onPark);
            Holder<SubscribableListener<Void>> blockedOn = new Holder<>();
            Page page = ExternalSourceDrainUtils.tryAdvanceOrPark(iterator, blockedOn);
            if (blockedOn.get() != null) {
                notifyPark(iterator, onPark);
                awaitListener(blockedOn.get());
                continue;
            }
            if (page == null) {
                return lines;
            }
            BytesRefBlock block = page.getBlock(0);
            for (int i = 0; i < block.getPositionCount(); i++) {
                lines.add(block.getBytesRef(i, scratch).utf8ToString());
            }
            page.releaseBlocks();
        }
    }

    private static void awaitReady(CloseableIterator<Page> pages, @Nullable IntConsumer onPark) throws Exception {
        SubscribableListener<Void> ready = pages.waitForReady();
        if (ready.isDone() == false) {
            notifyPark(pages, onPark);
            awaitListener(ready);
        }
    }

    private static void notifyPark(CloseableIterator<Page> pages, @Nullable IntConsumer onPark) {
        if (onPark != null && pages instanceof StreamingParallelParsingCoordinator.StreamingParallelIterator streaming) {
            onPark.accept(streaming.consumerChunkIndex());
        }
    }

    private static Thread findParkedWaitForRecycledBufferThread(List<Thread> threads) {
        String iteratorClass = StreamingParallelParsingCoordinator.StreamingParallelIterator.class.getName();
        for (Thread thread : threads) {
            if (thread.getState() != Thread.State.TIMED_WAITING) {
                continue;
            }
            StackTraceElement[] stack = thread.getStackTrace();
            boolean bufferWait = Arrays.stream(stack)
                .anyMatch(frame -> iteratorClass.equals(frame.getClassName()) && "waitForRecycledBuffer".equals(frame.getMethodName()));
            boolean poll = Arrays.stream(stack)
                .anyMatch(frame -> ArrayBlockingQueue.class.getName().equals(frame.getClassName()) && "poll".equals(frame.getMethodName()));
            if (bufferWait && poll) {
                return thread;
            }
        }
        return null;
    }

    private static Thread findParkedPoisonPutThread(List<Thread> threads) {
        String iteratorClass = StreamingParallelParsingCoordinator.StreamingParallelIterator.class.getName();
        for (Thread thread : threads) {
            Thread.State state = thread.getState();
            if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING) {
                continue;
            }
            for (StackTraceElement frame : thread.getStackTrace()) {
                if (iteratorClass.equals(frame.getClassName()) && "putPoisonAndSignal".equals(frame.getMethodName())) {
                    return thread;
                }
            }
        }
        return null;
    }

    private static void awaitListener(SubscribableListener<Void> ready) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();
        ready.addListener(ActionListener.wrap(v -> latch.countDown(), e -> {
            error.set(e instanceof Exception ex ? ex : new RuntimeException(e));
            latch.countDown();
        }));
        assertTrue("parked drain did not resume", latch.await(30, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw error.get();
        }
    }

    private static int newlineCount(byte[] bytes) {
        int n = 0;
        for (byte b : bytes) {
            if (b == '\n') {
                n++;
            }
        }
        return n;
    }

    /**
     * Drain on a helper thread so a missing inline-steal fails in {@code timeout} instead of hanging
     * the suite. Production {@code hasNext} parks on an unbounded latch.
     */
    private static List<String> collectLinesTimed(CloseableIterator<Page> iterator, long timeout, TimeUnit unit) throws Exception {
        AtomicReference<List<String>> got = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        Thread drain = new Thread(() -> {
            try {
                got.set(collectLines(iterator));
            } catch (Exception e) {
                failure.set(e);
            } finally {
                done.countDown();
            }
        });
        drain.start();
        if (done.await(timeout, unit) == false) {
            CountDownLatch closed = new CountDownLatch(1);
            Thread closer = new Thread(() -> {
                try {
                    iterator.close();
                } catch (Exception ignored) {
                    // timeout is the failure we want to surface
                } finally {
                    closed.countDown();
                }
            });
            closer.start();
            if (closed.await(2, TimeUnit.SECONDS) == false) {
                closer.interrupt();
            }
            drain.interrupt();
            drain.join(1_000);
            throw new AssertionError("drain did not finish in " + timeout + " " + unit);
        }
        if (failure.get() != null) {
            throw failure.get();
        }
        return got.get();
    }

    private static List<String> collectLinesSlow(CloseableIterator<Page> iterator, int sleepEveryNPages) throws Exception {
        List<String> lines = new ArrayList<>();
        try (iterator) {
            BytesRef scratch = new BytesRef();
            int pageOrdinal = 0;
            while (iterator.hasNext()) {
                Page page = iterator.next();
                BytesRefBlock block = page.<BytesRefBlock>getBlock(0);
                for (int i = 0; i < block.getPositionCount(); i++) {
                    lines.add(block.getBytesRef(i, scratch).utf8ToString());
                }
                page.releaseBlocks();
                pageOrdinal++;
                if (sleepEveryNPages > 0 && pageOrdinal % sleepEveryNPages == 0) {
                    Thread.sleep(1L);
                }
            }
        }
        return lines;
    }

    /**
     * Content with multi-line quoted fields where the embedded {@code \n} falls exactly on a chunk
     * boundary must not split the logical record across two parser-thread chunks.
     * <p>
     * Uses a tiny chunk size (64 bytes) so the quoted field's inner newline is almost certain to
     * land on a chunk boundary at some offset; the test verifies every record is delivered intact.
     */
    public void testMultiLineQuotedFieldsAcrossChunkBoundaries() throws Exception {
        // 50 records, some with multi-line quoted fields containing embedded \n
        StringBuilder sb = new StringBuilder();
        int recordCount = 0;
        for (int i = 0; i < 50; i++) {
            if (i % 5 == 0) {
                sb.append("\"multi\nline-").append(String.format(Locale.ROOT, "%04d", i)).append("\"\n");
            } else {
                sb.append("simple-").append(String.format(Locale.ROOT, "%04d", i)).append('\n');
            }
            recordCount++;
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newFixedThreadPool(6);
        try {
            // chunkSize=64 forces many splits; quoted \n must not become a chunk boundary
            QuoteAwareLineFormatReader reader = new QuoteAwareLineFormatReader(64);
            List<String> allLines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    new ByteArrayInputStream(bytes),
                    List.of("line"),
                    50,
                    4,
                    executor,
                    ErrorPolicy.STRICT
                )
            );

            assertEquals(recordCount, allLines.size());
            int multiLineCount = 0;
            for (String line : allLines) {
                if (line.startsWith("multi\nline-")) {
                    multiLineCount++;
                }
            }
            assertEquals("every 5th record is multi-line", 10, multiLineCount);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * When the chunk size is smaller than a single multi-line record (no record boundary in the
     * initial buffer), the coordinator must grow the buffer until it finds a real record boundary.
     */
    public void testGrowUntilRecordBoundaryForOversizedQuotedField() throws Exception {
        // One giant multi-line quoted field that is larger than the chunk size, followed by a
        // normal record. The coordinator must grow past the first \n inside the quoted field.
        StringBuilder sb = new StringBuilder();
        sb.append("\"");
        // ~200 bytes of quoted content with embedded \n every 40 chars
        for (int i = 0; i < 5; i++) {
            sb.append("chunk-of-text-that-is-about-forty-bytes!");
            if (i < 4) sb.append('\n');
        }
        sb.append("\"\n");
        sb.append("trailing-record\n");

        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newFixedThreadPool(6);
        try {
            // Chunk size smaller than the first record → forces growUntilRecordBoundary
            QuoteAwareLineFormatReader reader = new QuoteAwareLineFormatReader(64);
            List<String> allLines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    new ByteArrayInputStream(bytes),
                    List.of("line"),
                    50,
                    4,
                    executor,
                    ErrorPolicy.STRICT
                )
            );

            assertEquals(2, allLines.size());
            assertTrue("first record should contain embedded newlines", allLines.get(0).contains("\n"));
            assertEquals("trailing-record", allLines.get(1));
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * If the boundary scanner never reports a boundary (simulating a quoting-rule regression on a
     * non-EOF chunk), the segmentator's grow loop must fail fast with a bounded, diagnosable error
     * instead of reading the whole stream into one ever-growing buffer and livelocking. Without the
     * record-size bound this test would hang and the suite would time out. A small bound is injected
     * via the package-private iterator constructor so the cap trips cheaply.
     */
    public void testGrowLoopFailsFastWhenScannerNeverReportsBoundary() throws Exception {
        int maxRecordBytes = 8 * 1024;
        StringBuilder sb = new StringBuilder();
        while (sb.length() < 64 * 1024) {
            sb.append("some-row-of-bytes-with-a-trailing-newline-and-a-bit-of-padding\n");
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            NeverBoundaryFormatReader reader = new NeverBoundaryFormatReader(64);
            var iterator = new StreamingParallelParsingCoordinator.StreamingParallelIterator(
                reader,
                new ByteArrayInputStream(bytes),
                null,
                List.of("line"),
                50,
                4,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                maxRecordBytes,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            );
            RuntimeException ex = expectThrows(RuntimeException.class, () -> collectLines(iterator));
            String chain = ex.toString() + (ex.getCause() != null ? " | cause: " + ex.getCause() : "");
            assertTrue("expected a bounded grow-loop failure, got: " + chain, chain.contains("record exceeds [8kb]"));
        } finally {
            executor.shutdownNow();
        }
    }

    public void testGrowLoopStopsReadingAtRecordCapWithoutNewline() throws Exception {
        int maxRecordBytes = 8 * 1024;
        byte[] head = "a\nb\n".getBytes(StandardCharsets.UTF_8);
        long readLimit = 64L * maxRecordBytes;
        // The hard read guard detects unbounded consumption without requiring an unbounded fixture.
        CountingInputStream noNewline = new CountingInputStream(new InputStream() {
            private long pos;

            @Override
            public int read() throws IOException {
                byte[] one = new byte[1];
                return read(one, 0, 1) < 0 ? -1 : one[0];
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                if (pos >= readLimit) {
                    throw new IOException("read past the record cap");
                }
                int n = (int) Math.min(len, readLimit - pos);
                for (int i = 0; i < n; i++, pos++) {
                    b[off + i] = pos < head.length ? head[(int) pos] : (byte) 'x';
                }
                return n;
            }
        });
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(16));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> it = parallelReadWithBreaker(new LineFormatReader(64), noNewline, maxRecordBytes, breaker, executor);
            RuntimeException ex = expectThrows(RuntimeException.class, () -> collectLines(it));
            String chain = ex.toString() + (ex.getCause() != null ? " | cause: " + ex.getCause() : "");
            assertThat(chain, Matchers.containsString("record exceeds [8kb]"));
            assertThat(noNewline.getBytesRead(), Matchers.lessThanOrEqualTo((long) maxRecordBytes + head.length + 1));
        } finally {
            executor.shutdownNow();
        }
    }

    public void testGrowBufferIsChargedToBreaker() throws Exception {
        byte[] bytes = ("y".repeat(16 * 1024) + "\ntail\n").getBytes(StandardCharsets.UTF_8);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofKb(4));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> it = parallelReadWithBreaker(
                new LineFormatReader(64),
                new ByteArrayInputStream(bytes),
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                breaker,
                executor
            );
            // LimitedBreaker's message does not carry the label; the pool alone fits, so the trip is the grow buffer.
            expectThrows(CircuitBreakingException.class, () -> collectLines(it));
            assertEquals(0L, breaker.getUsed());
        } finally {
            executor.shutdownNow();
        }
    }

    /** What a read keeps charged for the one-column schema {@link LineFormatReader} resolves from chunk 0. */
    private static final long LINE_SCHEMA_BYTES = HeapEstimates.columnBytes("line".length());

    public void testGrowBufferChargeIsReleasedOnceParsed() throws Exception {
        int chunkSize = 64;
        int parallelism = 2;
        String big = "y".repeat(16 * 1024);
        byte[] bytes = (big + "\ntail\n").getBytes(StandardCharsets.UTF_8);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> it = parallelReadWithBreaker(
                new LineFormatReader(chunkSize),
                new ByteArrayInputStream(bytes),
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                breaker,
                executor
            );
            List<String> lines = new ArrayList<>();
            try (it) {
                BytesRef scratch = new BytesRef();
                while (it.hasNext()) {
                    Page page = it.next();
                    BytesRefBlock block = page.<BytesRefBlock>getBlock(0);
                    for (int i = 0; i < block.getPositionCount(); i++) {
                        lines.add(block.getBytesRef(i, scratch).utf8ToString());
                    }
                    page.releaseBlocks();
                }
                assertThat(
                    "only pool buffers and the schema chunk 0 bound may remain charged once every chunk is parsed",
                    breaker.getUsed(),
                    Matchers.lessThanOrEqualTo((long) (parallelism + 1) * chunkSize + LINE_SCHEMA_BYTES)
                );
            }
            assertEquals(List.of(big, "tail"), lines);
            assertEquals(0L, breaker.getUsed());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * A planner-bound read keeps the header names and the schema chunk 0 infers for the rest of the read, and a read
     * whose schema the planner settled is bounded by the ceiling rather than by {@code schema_max_fields}, so both
     * stay charged to the breaker until the read closes.
     */
    public void testPlannerBoundReadChargesTheSchemaChunkZeroKeepsUntilClose() throws Exception {
        int columns = 2_000;
        long retained = WideHeaderLineFormatReader.retainedBytes(columns);
        byte[] bytes = "a\nb\nc\nd\ne\nf\n".repeat(20).getBytes(StandardCharsets.UTF_8);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(16));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> it = parallelReadBoundWithBreaker(
                new WideHeaderLineFormatReader(64, columns),
                bytes,
                List.of(pinColumn("line")),
                breaker,
                executor
            );
            int lines = 0;
            try (it) {
                while (it.hasNext()) {
                    Page page = it.next();
                    lines += page.getPositionCount();
                    page.releaseBlocks();
                    assertThat(breaker.getUsed(), Matchers.greaterThanOrEqualTo(retained));
                }
            }
            assertEquals(120, lines);
            assertEquals(0L, breaker.getUsed());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * A read with no settled schema keeps the schema chunk 0 infers for the rest of the read too, and
     * {@code schema_max_fields} may be set as high as the ceiling a settled schema is bounded by, so it stays charged
     * to the breaker until the read closes as well.
     */
    public void testUnboundReadChargesTheSchemaChunkZeroInfersUntilClose() throws Exception {
        int columns = 2_000;
        long bound = WideHeaderLineFormatReader.retainedBytes(columns) - WideHeaderLineFormatReader.headerNameBytes(columns);
        byte[] bytes = "a\nb\nc\nd\ne\nf\n".repeat(20).getBytes(StandardCharsets.UTF_8);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(16));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> it = parallelReadBoundWithBreaker(
                new WideHeaderLineFormatReader(64, columns),
                bytes,
                null,
                breaker,
                executor
            );
            int lines = 0;
            try (it) {
                while (it.hasNext()) {
                    Page page = it.next();
                    lines += page.getPositionCount();
                    page.releaseBlocks();
                    assertThat(breaker.getUsed(), Matchers.greaterThanOrEqualTo(bound));
                }
            }
            assertEquals(120, lines);
            assertEquals(0L, breaker.getUsed());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * A schema too wide to keep under the breaker fails the read as a 429 and leaves nothing charged. The limit is
     * below what capturing chunk 0's header names alone charges, so the trip happens in the capture, and the 429 the
     * read fails with must be that one. Binding the schema charges more than the capture, so a swallowed capture trip
     * would still fail the read with a 429, but for the bind's charge rather than the header names'.
     */
    public void testPlannerBoundReadTripsOnTheSchemaChunkZeroKeeps() throws Exception {
        int columns = 2_000;
        byte[] bytes = "a\nb\nc\n".repeat(20).getBytes(StandardCharsets.UTF_8);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(WideHeaderLineFormatReader.headerNameBytes(columns) / 2));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> it = parallelReadBoundWithBreaker(
                new WideHeaderLineFormatReader(64, columns),
                bytes,
                List.of(pinColumn("line")),
                breaker,
                executor
            );
            try (it) {
                CircuitBreakingException e = expectThrows(CircuitBreakingException.class, () -> collectLines(it));
                assertEquals(WideHeaderLineFormatReader.headerNameBytes(columns), e.getBytesWanted());
            }
            assertEquals(0L, breaker.getUsed());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * A header wider than can be read is the user's to fix, so capturing it under a settled schema fails the read with
     * that 400 and warns the operator about nothing.
     */
    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator:WARN",
        reason = "asserts the too-wide header is not logged as a header-read warning"
    )
    public void testAPinnedReadOfAHeaderTooWideToReadFailsWithoutAWarning() throws Exception {
        int width = ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS + 1;
        StringBuilder csv = new StringBuilder();
        for (int i = 0; i < width; i++) {
            csv.append(i == 0 ? "" : ",").append('c').append(i);
        }
        csv.append("\n1\n2\n");
        byte[] bytes = csv.toString().getBytes(StandardCharsets.UTF_8);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(256));
        BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        SegmentableFormatReader reader = (SegmentableFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of());
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (MockLog mockLog = MockLog.capture(StreamingParallelParsingCoordinator.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no warning from the coordinator",
                    StreamingParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*"
                )
            );
            CloseableIterator<Page> it = parallelReadBoundWithBreaker(reader, bytes, List.of(pinColumn("c0")), breaker, executor);
            try (it) {
                ExternalClientException e = expectThrows(ExternalClientException.class, () -> collectLines(it));
                assertEquals(RestStatus.BAD_REQUEST, e.status());
                assertThat(
                    e.getMessage(),
                    Matchers.containsString("the file has more than [" + ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS + "] columns")
                );
            }
            mockLog.assertAllExpectationsMatched();
        } finally {
            executor.shutdownNow();
        }
        assertEquals(0L, breaker.getUsed());
    }

    private static CloseableIterator<Page> parallelReadBoundWithBreaker(
        SegmentableFormatReader reader,
        byte[] bytes,
        @Nullable List<DatasetField> readSchema,
        CircuitBreaker breaker,
        Executor executor
    ) throws IOException {
        return StreamingParallelParsingCoordinator.parallelRead(
            reader,
            new ByteArrayInputStream(bytes),
            null,
            List.of("line"),
            50,
            2,
            executor,
            ErrorPolicy.STRICT,
            readSchema,
            0L,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            null,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            StreamingParallelParsingCoordinator.WarningSinks.NONE,
            StreamingSegmentatorAdmission.unbounded(),
            breaker,
            ExternalReadCounters.NOOP,
            null
        );
    }

    public void testEarlyCloseReleasesGrowBuffers() throws Exception {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 50; i++) {
            sb.append("z".repeat(1024)).append(i).append('\n');
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> it = parallelReadWithBreaker(
                new LineFormatReader(64),
                new ByteArrayInputStream(bytes),
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                breaker,
                executor
            );
            try (it) {
                assertTrue(it.hasNext());
                it.next().releaseBlocks();
            }
            assertEquals(0L, breaker.getUsed());
        } finally {
            executor.shutdownNow();
        }
    }

    public void testGrowBufferRegisteredAfterInterruptedCloseIsRefunded() throws Exception {
        CountDownLatch trimmingCharged = new CountDownLatch(1);
        CountDownLatch resumeAllocation = new CountDownLatch(1);
        AtomicInteger growCharges = new AtomicInteger();
        AtomicInteger schemaCharges = new AtomicInteger();
        LimitedBreaker breaker = new LimitedBreaker("close-race", growScenarioLimit()) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (label.equals("csv_schema_inference")) {
                    schemaCharges.incrementAndGet();
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
                if (label.equals("streaming-parse-grow-buffer") && growCharges.incrementAndGet() == 2) {
                    // Only scheduling is controlled; CSV inference and its breaker failure use the real reader.
                    trimmingCharged.countDown();
                    safeAwait(resumeAllocation);
                }
            }
        };
        BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        SegmentableFormatReader reader = (SegmentableFormatReader) new CsvFormatReader(blockFactory).withConfig(
            Map.of("header_row", false, "schema_sample_size", 1)
        );
        assertEquals(GROW_SCENARIO_CHUNK, reader.minimumSegmentSize());
        byte[] bytes = ("x".repeat(GROW_SCENARIO_RECORD) + "\n").getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (
            CloseableIterator<Page> iterator = parallelReadWithBreaker(
                reader,
                new ByteArrayInputStream(bytes),
                List.of("c0"),
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                breaker,
                executor
            )
        ) {
            safeAwait(trimmingCharged);
            try {
                Thread.currentThread().interrupt();
                iterator.close();
            } finally {
                Thread.interrupted();
            }
            resumeAllocation.countDown();
            executor.shutdown();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            assertEquals(0L, breaker.getUsed());
            assertEquals(0, schemaCharges.get());
        } finally {
            resumeAllocation.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    public void testGrowBufferIsRefundedWhenFirstChunkPreparationFails() throws Exception {
        ByteSizeValue limit = growScenarioLimit();
        // CsvFormatReader#estimateRowBytes of the single-column sample row: what schema inference charges for it
        long inferenceCharge = 16L + 8L + 40L + 2L * GROW_SCENARIO_RECORD;
        long headroomAfterTrim = limit.getBytes() - HeapFootprint.byteArrayBytes(GROW_SCENARIO_CHUNK) - HeapFootprint.byteArrayBytes(
            GROW_SCENARIO_RECORD + 1
        );
        // At G1 region sizes that round the 2 MiB grow buffer up to 4 MiB, surviving the grow loop's peak leaves enough
        // headroom for schema inference to succeed, so the failure this test needs cannot be provoked by a breaker limit.
        assumeTrue("grow buffer footprint leaves room for schema inference at this region size", headroomAfterTrim < inferenceCharge);
        CircuitBreaker breaker = newLimitedBreaker(limit);
        BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        SegmentableFormatReader reader = (SegmentableFormatReader) new CsvFormatReader(blockFactory).withConfig(
            Map.of("header_row", false, "schema_sample_size", 1)
        );
        assertEquals(GROW_SCENARIO_CHUNK, reader.minimumSegmentSize());
        byte[] bytes = ("x".repeat(GROW_SCENARIO_RECORD) + "\n").getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (
            CloseableIterator<Page> iterator = parallelReadWithBreaker(
                reader,
                new ByteArrayInputStream(bytes),
                List.of("c0"),
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                breaker,
                executor
            )
        ) {
            executor.shutdown();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            // A breaker trip during schema inference is a resource failure: it surfaces as the breaker's own 429, not as
            // a malformed-data ExternalClientException.
            CircuitBreakingException ex = expectThrows(CircuitBreakingException.class, iterator::hasNext);
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ex.status());
            assertEquals(HeapFootprint.byteArrayBytes(reader.minimumSegmentSize()), breaker.getUsed());
        } finally {
            executor.shutdownNow();
        }
        assertEquals(0L, breaker.getUsed());
    }

    /** CSV's chunk size: the {@link SegmentableFormatReader#minimumSegmentSize()} default. */
    private static final int GROW_SCENARIO_CHUNK = 1024 * 1024;
    /** A single record between one and two chunks, so the grow loop allocates a 2-chunk buffer and then trims it. */
    private static final int GROW_SCENARIO_RECORD = 1792 * 1024;

    /**
     * Breaker limit for the single {@link #GROW_SCENARIO_RECORD} CSV record: the 5 MiB these tests were written
     * against, plus what footprint charging adds on top of each array live at the grow loop's peak (the pool chunk,
     * the 2-chunk grow buffer and the trimmed record copy, newline included). Keeps the peak's slack the same at
     * every G1 region size.
     */
    private static ByteSizeValue growScenarioLimit() {
        long overhead = 0;
        for (long length : new long[] { GROW_SCENARIO_CHUNK, 2L * GROW_SCENARIO_CHUNK, GROW_SCENARIO_RECORD + 1L }) {
            overhead += HeapFootprint.byteArrayBytes(length) - length;
        }
        return ByteSizeValue.ofBytes(ByteSizeValue.ofMb(5).getBytes() + overhead);
    }

    public void testGrowCrDelimitedRecordsBelowRecordCap() throws Exception {
        String payload = "x".repeat(128 * 1024);
        Settings settings = Settings.builder().put(NdJsonFormatReader.SEGMENT_SIZE_SETTING, "64kb").build();
        NdJsonFormatReader reader = new NdJsonFormatReader(settings, TEST_BLOCK_FACTORY, null);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(16));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            for (String terminator : List.of("\n", "\r", "\r\n")) {
                StringBuilder content = new StringBuilder();
                for (int i = 0; i < 3; i++) {
                    content.append("{\"id\":").append(i).append(",\"name\":\"").append(payload).append("\"}").append(terminator);
                }
                int rows = 0;
                try (
                    CloseableIterator<Page> iterator = parallelReadWithBreaker(
                        reader,
                        new ByteArrayInputStream(content.toString().getBytes(StandardCharsets.UTF_8)),
                        List.of(),
                        256 * 1024,
                        breaker,
                        executor
                    )
                ) {
                    while (iterator.hasNext()) {
                        Page page = iterator.next();
                        rows += page.getPositionCount();
                        page.releaseBlocks();
                    }
                }
                assertEquals(3, rows);
                assertEquals(0L, breaker.getUsed());
            }
        } finally {
            executor.shutdownNow();
        }
    }

    public void testGrowRecordsAtRecordCapAreAccepted() throws Exception {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            for (int maxRecordBytes : new int[] { 64, 128, 130 }) {
                for (String terminator : List.of("", "\n")) {
                    String line = "x".repeat(maxRecordBytes - terminator.length());
                    byte[] bytes = (line + terminator).getBytes(StandardCharsets.UTF_8);
                    assertEquals(
                        List.of(line),
                        collectLines(
                            parallelReadWithBreaker(
                                new LineFormatReader(64),
                                new ByteArrayInputStream(bytes),
                                maxRecordBytes,
                                breaker,
                                executor
                            )
                        )
                    );
                    assertEquals(0L, breaker.getUsed());
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    public void testGrowRecordsAboveRecordCapAreRejected() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            for (int maxRecordBytes : new int[] { 64, 128, 130 }) {
                CircuitBreaker breaker = newLimitedBreaker(
                    ByteSizeValue.ofBytes(maxRecordBytes == 64 ? HeapFootprint.byteArrayBytes(64) : 1024 * 1024)
                );
                for (String terminator : List.of("", "\n")) {
                    byte[] bytes = ("x".repeat(maxRecordBytes + 1 - terminator.length()) + terminator).getBytes(StandardCharsets.UTF_8);
                    RuntimeException ex = expectThrows(
                        RuntimeException.class,
                        () -> collectLines(
                            parallelReadWithBreaker(
                                new LineFormatReader(64),
                                new ByteArrayInputStream(bytes),
                                maxRecordBytes,
                                breaker,
                                executor
                            )
                        )
                    );
                    assertThat(ex.getMessage(), Matchers.containsString("record exceeds [" + ByteSizeValue.ofBytes(maxRecordBytes) + "]"));
                    assertEquals(0L, breaker.getUsed());
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    public void testQuotedCarriageReturnNearRecordCapWithShortReads() throws Exception {
        int maxRecordBytes = 130;
        String value = "x".repeat(maxRecordBytes - 4) + "\r";
        byte[] bytes = ("\"" + value + "\"\n").getBytes(StandardCharsets.UTF_8);
        InputStream stream = new ByteArrayInputStream(bytes) {
            @Override
            public synchronized int read(byte[] b, int off, int len) {
                return super.read(b, off, Math.min(len, 1));
            }
        };
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            assertEquals(
                List.of(value),
                collectLines(parallelReadWithBreaker(new QuoteAwareLineFormatReader(64), stream, maxRecordBytes, breaker, executor))
            );
            assertEquals(0L, breaker.getUsed());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Which schema the coordinator resolves a first chunk through, in each of the three states the planner's pin can
     * arrive in. The reader carries the query's projection, which must never reach the resolve: a settled pin must,
     * and with no pin (null or empty) the resolve must carry nothing, so {@code schema_max_fields} bounds it. Passing an
     * empty pin straight through is width-equivalent, so the unsettled arms do not assert which form the absence took.
     */
    public void testTheFirstChunkResolveSeesThePinAndNotTheProjection() throws Exception {
        List<DatasetField> projection = List.of(pinColumn("line"));
        List<DatasetField> settled = List.of(pinColumn("line"), pinColumn("unprojected"));
        byte[] bytes = "a\nb\n".getBytes(StandardCharsets.UTF_8);
        for (List<DatasetField> readSchema : Arrays.<List<DatasetField>>asList(settled, List.of(), null)) {
            String arm = "readSchema=" + readSchema;
            LineFormatReader reader = (LineFormatReader) new LineFormatReader(64).withSchema(projection);
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(16));
            ExecutorService executor = Executors.newFixedThreadPool(2);
            try (CloseableIterator<Page> it = parallelReadBoundWithBreaker(reader, bytes, readSchema, breaker, executor)) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            } finally {
                executor.shutdownNow();
            }
            assertEquals(arm + ": the first chunk is resolved once per file", 1, reader.metadataCalls.get());
            if (readSchema == settled) {
                assertEquals(arm + ": a settled schema is what the resolve is bounded by", settled, reader.metadataSchema.get());
            } else {
                // Both readers' widthBound() treat null and an empty list alike, so what this has to pin is that
                // the resolve did not receive the projection - not which of the two forms the absence took, which
                // would go red on a refactor that changes no width.
                List<DatasetField> resolved = reader.metadataSchema.get();
                assertFalse(
                    arm + ": with nothing settled the resolve runs on the cap, not on the projection, but got " + resolved,
                    resolved != null && resolved.isEmpty() == false
                );
            }
            assertEquals(arm + ": nothing stays charged", 0L, breaker.getUsed());
        }
    }

    /**
     * The copy minted only to resolve the first chunk's schema is closed once the resolve is done, and the caller's
     * reader is not.
     */
    public void testTheFirstChunkResolveClosesItsCopy() throws Exception {
        LineFormatReader reader = new LineFormatReader(64);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(16));
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (
            CloseableIterator<Page> it = parallelReadBoundWithBreaker(
                reader,
                "a\nb\n".getBytes(StandardCharsets.UTF_8),
                null,
                breaker,
                executor
            )
        ) {
            while (it.hasNext()) {
                it.next().releaseBlocks();
            }
        } finally {
            executor.shutdownNow();
        }
        LineFormatReader resolving = reader.metadataReader.get();
        assertNotNull("the first chunk is resolved", resolving);
        assertNotSame("the resolve runs on a minted copy", reader, resolving);
        assertEquals("the resolve copy is closed once", 1, resolving.closes.get());
        assertEquals("the caller's reader is not closed", 0, reader.closes.get());
    }

    private static CloseableIterator<Page> parallelReadWithBreaker(
        SegmentableFormatReader reader,
        InputStream stream,
        int maxRecordBytes,
        CircuitBreaker breaker,
        Executor executor
    ) throws IOException {
        return parallelReadWithBreaker(reader, stream, List.of("line"), maxRecordBytes, breaker, executor);
    }

    private static CloseableIterator<Page> parallelReadWithBreaker(
        SegmentableFormatReader reader,
        InputStream stream,
        List<String> projectedColumns,
        int maxRecordBytes,
        CircuitBreaker breaker,
        Executor executor
    ) throws IOException {
        return StreamingParallelParsingCoordinator.parallelRead(
            reader,
            stream,
            null,
            projectedColumns,
            50,
            2,
            executor,
            ErrorPolicy.STRICT,
            null,
            0L,
            maxRecordBytes,
            null,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            StreamingParallelParsingCoordinator.WarningSinks.NONE,
            StreamingSegmentatorAdmission.unbounded(),
            breaker,
            ExternalReadCounters.NOOP,
            null
        );
    }

    private static void drainParallelRead(
        SegmentableFormatReader reader,
        InputStream stream,
        StorageObject storageObject,
        CircuitBreaker breaker,
        Executor executor,
        int parallelism
    ) throws IOException {
        try (
            CloseableIterator<Page> it = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                stream,
                storageObject,
                List.of("line"),
                50,
                parallelism,
                executor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                breaker,
                ExternalReadCounters.NOOP,
                null
            )
        ) {
            while (it.hasNext()) {
                it.next().releaseBlocks();
            }
        }
    }

    private static byte[] repeatingLines(int minBytes) {
        StringBuilder sb = new StringBuilder(minBytes + 16);
        int i = 0;
        while (sb.length() < minBytes) {
            sb.append("line-").append(i++).append('\n');
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] gzipBytes(byte[] input) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(baos)) {
            gz.write(input);
        }
        return baos.toByteArray();
    }

    private static byte[] zstdBytes(byte[] input) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ZstdOutputStream zstd = new ZstdOutputStream(baos)) {
            zstd.write(input);
        }
        return baos.toByteArray();
    }

    /**
     * A {@code external_max_record_size} cap-hit must honor the read {@link ErrorPolicy}: a strict policy keeps
     * hard-failing (as before), while a non-strict policy degrades gracefully — it truncates the read
     * at the undelimitable record and returns the records parsed before it (truncate-at-failure, since
     * an unclosed record has no resumption point). The fixture is a handful of clean records followed
     * by an unclosed quoted field that the quote-aware splitter can never close, so the grow loop
     * exceeds the (small, injected) cap.
     */
    public void testCapHitFailsUnderStrictButTruncatesToPartialUnderLenient() throws Exception {
        int leadingRecords = 6;
        int maxRecordBytes = 4096;
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < leadingRecords; i++) {
            sb.append("rec-").append(String.format(Locale.ROOT, "%04d", i)).append('\n');
        }
        // Unclosed quoted field, no terminator and no record after it: the quote-aware splitter stays
        // "in quotes" forever so no boundary is found and the grow loop trips the cap.
        sb.append('"').append("x".repeat(8 * 1024));
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);

        // Strict: the cap-hit is still a hard failure.
        ExecutorService strictExecutor = Executors.newFixedThreadPool(6);
        try {
            QuoteAwareLineFormatReader reader = new QuoteAwareLineFormatReader(512);
            var strictIterator = new StreamingParallelParsingCoordinator.StreamingParallelIterator(
                reader,
                new ByteArrayInputStream(bytes),
                null,
                List.of("line"),
                50,
                4,
                strictExecutor,
                ErrorPolicy.STRICT,
                null,
                0L,
                maxRecordBytes,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            );
            RuntimeException ex = expectThrows(RuntimeException.class, () -> collectLines(strictIterator));
            String chain = ex.toString() + (ex.getCause() != null ? " | cause: " + ex.getCause() : "");
            assertTrue("strict policy must still hard-fail on the cap-hit, got: " + chain, chain.contains("record exceeds [4kb]"));
        } finally {
            strictExecutor.shutdownNow();
        }

        // Non-strict: truncate at the cap-hit and return the prefix records parsed so far.
        // Drain through production tryAdvance/isExhausted so a reachedEof gate cannot
        // mis-classify this opted-into truncation as a failure.
        ExecutorService lenientExecutor = Executors.newFixedThreadPool(6);
        try (
            var lenientIterator = new StreamingParallelParsingCoordinator.StreamingParallelIterator(
                new QuoteAwareLineFormatReader(512),
                new ByteArrayInputStream(bytes),
                null,
                List.of("line"),
                50,
                4,
                lenientExecutor,
                ErrorPolicy.LENIENT,
                null,
                0L,
                maxRecordBytes,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            )
        ) {
            List<String> got = drainLinesViaTryAdvanceOrPark(lenientIterator);
            assertEquals("non-strict policy must return the records parsed before the cap-hit", leadingRecords, got.size());
            for (int i = 0; i < leadingRecords; i++) {
                assertEquals("rec-" + String.format(Locale.ROOT, "%04d", i), got.get(i));
            }
        } finally {
            lenientExecutor.shutdownNow();
        }
    }

    /**
     * Under a non-strict policy the truncation must surface a partial-results warning the operator can
     * relay to the client. The segmentator records that warning through the {@code partialResultsWarningSink}
     * rather than emitting a {@link HeaderWarning} directly, precisely because it runs on a forked worker
     * whose response headers never reach the client (see {@code AsyncExternalSourceOperator}, #835). This
     * runs on a real multi-threaded executor and asserts the sink receives the message regardless of which
     * thread the segmentator ran on — the property a same-thread executor would have masked. The cap is hit
     * on the very first record (the splitter never reports a boundary), so no chunk is dispatched.
     */
    public void testTruncationRoutesWarningToSinkUnderLenient() throws Exception {
        int maxRecordBytes = 4096;
        StringBuilder sb = new StringBuilder();
        while (sb.length() < 64 * 1024) {
            sb.append("some-row-of-bytes-with-a-trailing-newline-and-a-bit-of-padding\n");
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);

        List<String> sink = new CopyOnWriteArrayList<>();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            NeverBoundaryFormatReader reader = new NeverBoundaryFormatReader(64);
            var iterator = new StreamingParallelParsingCoordinator.StreamingParallelIterator(
                reader,
                new ByteArrayInputStream(bytes),
                null,
                List.of("line"),
                50,
                4,
                executor,
                ErrorPolicy.LENIENT,
                null,
                0L,
                maxRecordBytes,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                new StreamingParallelParsingCoordinator.WarningSinks(sink::add, null)
            );
            List<String> got = collectLines(iterator);
            assertEquals("an undelimitable first record yields no rows under truncation", 0, got.size());
        } finally {
            executor.shutdownNow();
        }

        assertEquals("truncation must record exactly one partial-results warning", 1, sink.size());
        assertEquals("Record exceeds [4kb]; results are partial", sink.get(0));
    }

    /**
     * When no sink is wired (tests, benchmarks, and any non-operator caller), the truncation warning
     * falls back to a direct {@link HeaderWarning} on the segmentator thread. A same-thread executor runs
     * the segmentator on the test thread so {@link org.elasticsearch.test.ESTestCase}'s registered
     * {@code ThreadContext} can observe the emitted warning. This locks the fallback contract; the
     * client-facing propagation is covered by {@code ExternalMaxRecordSizeTruncationIT}.
     */
    public void testTruncationFallsBackToHeaderWarningWhenNoSink() throws Exception {
        int maxRecordBytes = 4096;
        StringBuilder sb = new StringBuilder();
        while (sb.length() < 64 * 1024) {
            sb.append("some-row-of-bytes-with-a-trailing-newline-and-a-bit-of-padding\n");
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);

        Executor sameThread = Runnable::run;
        NeverBoundaryFormatReader reader = new NeverBoundaryFormatReader(64);
        var iterator = new StreamingParallelParsingCoordinator.StreamingParallelIterator(
            reader,
            new ByteArrayInputStream(bytes),
            null,
            List.of("line"),
            50,
            4,
            sameThread,
            ErrorPolicy.LENIENT,
            null,
            0L,
            maxRecordBytes,
            null,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            StreamingParallelParsingCoordinator.WarningSinks.NONE
        );
        List<String> got = collectLines(iterator);
        assertEquals("an undelimitable first record yields no rows under truncation", 0, got.size());

        List<String> warnings = drainWarnings();
        assertTrue(
            "expected a client-visible partial-results warning, got: " + warnings,
            warnings.stream().anyMatch(w -> w.equals("Record exceeds [4kb]; results are partial"))
        );
    }

    /** Drain and clear the response {@code Warning} headers accumulated on the test thread context. */
    private List<String> drainWarnings() {
        List<String> raw = threadContext.getResponseHeaders().getOrDefault("Warning", List.of());
        List<String> messages = raw.stream().map(s -> HeaderWarning.extractWarningValueFromWarningHeader(s, false)).toList();
        threadContext.stashContext();
        return messages;
    }

    /**
     * A large stream where every Nth record has a multi-line quoted field: verifies order
     * preservation and correct record count end-to-end under realistic parallelism.
     */
    public void testLargeStreamWithInterspersedMultiLineRecords() throws Exception {
        int totalRecords = 2000;
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < totalRecords; i++) {
            if (i % 7 == 0) {
                sb.append("\"quoted\nrecord-").append(String.format(Locale.ROOT, "%04d", i)).append("\"\n");
            } else {
                sb.append("plain-").append(String.format(Locale.ROOT, "%04d", i)).append('\n');
            }
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newFixedThreadPool(10);
        try {
            QuoteAwareLineFormatReader reader = new QuoteAwareLineFormatReader(512);
            List<String> allLines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    new ByteArrayInputStream(bytes),
                    List.of("line"),
                    100,
                    6,
                    executor,
                    ErrorPolicy.STRICT
                )
            );

            assertEquals(totalRecords, allLines.size());
            for (int i = 0; i < totalRecords; i++) {
                String line = allLines.get(i);
                if (i % 7 == 0) {
                    String expected = "quoted\nrecord-" + String.format(Locale.ROOT, "%04d", i);
                    assertEquals("record " + i, expected, line);
                } else {
                    String expected = "plain-" + String.format(Locale.ROOT, "%04d", i);
                    assertEquals("record " + i, expected, line);
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * When all records are simple (no quoting), the quote-aware boundary finder must behave
     * identically to the naive newline finder — regression guard.
     */
    public void testQuoteAwareReaderWithNoQuotedFieldsMatchesNaiveBehavior() throws Exception {
        int lineCount = 500;
        String content = buildContent(lineCount);
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newFixedThreadPool(6);
        try {
            QuoteAwareLineFormatReader reader = new QuoteAwareLineFormatReader(256);
            List<String> allLines = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    new ByteArrayInputStream(bytes),
                    List.of("line"),
                    50,
                    4,
                    executor,
                    ErrorPolicy.STRICT
                )
            );

            assertEquals(lineCount, allLines.size());
            for (int i = 0; i < lineCount; i++) {
                assertEquals("line-" + String.format(Locale.ROOT, "%04d", i), allLines.get(i));
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * End-to-end test: drives {@link NdJsonFormatReader} through the streaming parallel coordinator,
     * verifying that chunk splitting at record boundaries, schema inference from the first chunk, and
     * multi-chunk ordered output all work with the real NDJSON parser.
     * <p>
     * Uses a 64 KiB segment size (the minimum) with ~4 000 records (~300 KiB) so the coordinator
     * produces 4–5 chunks. Projects a single {@code "name"} keyword column for easy comparison with
     * the existing {@link #collectLines} helper.
     */
    public void testNdJsonFormatReaderStreamingParallel() throws Exception {
        int recordCount = 4000;
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < recordCount; i++) {
            sb.append(String.format(Locale.ROOT, "{\"id\":%d,\"name\":\"record-%04d\",\"value\":%d}\n", i, i, i * 7));
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);

        Settings settings = Settings.builder().put(NdJsonFormatReader.SEGMENT_SIZE_SETTING, "64kb").build();
        NdJsonFormatReader reader = new NdJsonFormatReader(settings, TEST_BLOCK_FACTORY, null);

        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            List<String> names = collectLines(
                StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    new ByteArrayInputStream(bytes),
                    List.of("name"),
                    100,
                    4,
                    executor,
                    ErrorPolicy.STRICT
                )
            );

            assertEquals(recordCount, names.size());
            for (int i = 0; i < recordCount; i++) {
                assertEquals("record " + i, "record-" + String.format(Locale.ROOT, "%04d", i), names.get(i));
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Variant of {@link #testNdJsonFormatReaderStreamingParallel()} that projects no columns,
     * exercising the {@code COUNT(*)} fast path where the NDJSON decoder only counts records without
     * materialising field values. The coordinator must still split and order chunks correctly.
     */
    public void testNdJsonFormatReaderStreamingParallelCountOnly() throws Exception {
        int recordCount = 5000;
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < recordCount; i++) {
            sb.append(String.format(Locale.ROOT, "{\"id\":%d,\"name\":\"row-%04d\"}\n", i, i));
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);

        Settings settings = Settings.builder().put(NdJsonFormatReader.SEGMENT_SIZE_SETTING, "64kb").build();
        NdJsonFormatReader reader = new NdJsonFormatReader(settings, TEST_BLOCK_FACTORY, null);

        ExecutorService executor = Executors.newFixedThreadPool(6);
        try {
            int totalRows = 0;
            try (
                CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                    reader,
                    new ByteArrayInputStream(bytes),
                    List.of(),
                    200,
                    4,
                    executor,
                    ErrorPolicy.STRICT
                )
            ) {
                while (pages.hasNext()) {
                    Page page = pages.next();
                    totalRows += page.getPositionCount();
                    page.releaseBlocks();
                }
            }
            assertEquals(recordCount, totalRows);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * With lazy open, a rejected segmentator never invokes the opener. close() must not wait for a
     * 60s poll of work that will never start.
     */
    public void testSegmentatorRejectionDoesNotOpenStream() throws Exception {
        AtomicInteger opens = new AtomicInteger();
        StreamingParallelParsingCoordinator.StreamOpener opener = () -> {
            opens.incrementAndGet();
            return new ByteArrayInputStream("line-0000\n".getBytes(StandardCharsets.UTF_8));
        };
        LineFormatReader reader = new LineFormatReader(1024);
        Executor rejectingExecutor = r -> { throw new RejectedExecutionException("pool is shut down"); };

        StreamingParallelParsingCoordinator.StreamingParallelIterator iterator =
            new StreamingParallelParsingCoordinator.StreamingParallelIterator(
                reader,
                opener,
                null,
                List.of("line"),
                50,
                4,
                rejectingExecutor,
                ErrorPolicy.STRICT,
                null,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE,
                StreamingSegmentatorAdmission.unbounded(),
                NoopCircuitBreaker.INSTANCE,
                ExternalReadCounters.NOOP,
                null,
                null
            );
        assertEquals("rejected segmentator must not open the stream", 0, opens.get());
        long startNanos = System.nanoTime();
        iterator.close();
        assertTrue(
            "close of a never-started iterator must be prompt",
            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos) < 1_000
        );
        assertEquals(0, opens.get());
    }

    /**
     * The opener runs only after admission hands the segmentator a pool thread — a second read
     * queued behind a blocked first one must not GET (or acquire a permit) while still pending.
     */
    public void testOpenerRunsAfterAdmission() throws Exception {
        CountDownLatch holdFirst = new CountDownLatch(1);
        CountDownLatch firstOpened = new CountDownLatch(1);
        AtomicInteger secondOpens = new AtomicInteger();
        StreamingSegmentatorAdmission admission = new StreamingSegmentatorAdmission(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            StreamingParallelParsingCoordinator.StreamOpener first = () -> {
                firstOpened.countDown();
                try {
                    holdFirst.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted waiting to release first opener", e);
                }
                return new ByteArrayInputStream("line-0000\n".getBytes(StandardCharsets.UTF_8));
            };
            StreamingParallelParsingCoordinator.StreamOpener second = () -> {
                secondOpens.incrementAndGet();
                return new ByteArrayInputStream("line-0001\n".getBytes(StandardCharsets.UTF_8));
            };
            CloseableIterator<Page> firstIt = openerRead(first, pool, admission);
            assertTrue(firstOpened.await(5, TimeUnit.SECONDS));
            CloseableIterator<Page> secondIt = openerRead(second, pool, admission);
            assertEquals("pending iterator must not invoke the opener", 0, secondOpens.get());
            assertEquals(1, admission.pending());
            holdFirst.countDown();
            collectLines(firstIt);
            collectLines(secondIt);
            assertEquals(1, secondOpens.get());
            assertBusy(() -> {
                assertEquals(0, admission.running());
                assertEquals(0, admission.pending());
            });
        } finally {
            holdFirst.countDown();
            pool.shutdownNow();
        }
    }

    /**
     * Open 403/404 must keep the opener's type and message — not
     * {@code ExternalFailures.surface(..., "Streaming parallel parsing failed")}.
     * S3-shaped 403/404 are {@link IOException} (sneaky-rethrown). An already-typed
     * {@link ExternalClientException} takes the unchecked {@code rethrowOpenFailure} branch as-is.
     */
    public void testOpenFailurePreservesTypeAndMessage() throws Exception {
        assertOpenFailurePreserved(
            new IOException(
                "Access denied reading [s3://bucket/key] (403). Verify the access_key and secret_key configured on the data source, "
                    + "or set auth=anonymous if the bucket is public."
            )
        );
        assertOpenFailurePreserved(new IOException("Object not found: s3://bucket/key"));
        assertOpenFailurePreserved(ExternalFailures.rowError(null, "Access denied reading [s3://bucket/key]"));
    }

    private void assertOpenFailurePreserved(Exception failure) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            StreamingParallelParsingCoordinator.StreamOpener failing = () -> {
                if (failure instanceof RuntimeException re) {
                    throw re;
                }
                throw (IOException) failure;
            };
            Exception thrown = expectThrows(failure.getClass(), () -> collectLines(openerRead(failing, pool)));
            assertSame(failure, thrown);
            assertEquals(failure.getMessage(), thrown.getMessage());
            assertFalse(
                "open failure must not be wrapped as a streaming-parse surface",
                thrown.getMessage().contains("Streaming parallel parsing failed")
            );
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * {@code tryAdvance} must throw the opener failure even after {@code close()}. Closed-first
     * used to return null and the AESOF drain treated that as EOF, swallowing 403/404 on cancel.
     */
    public void testTryAdvanceSurfacesOpenFailureAfterClose() throws Exception {
        IOException failure = new IOException("Access denied reading [s3://bucket/key] (403)");
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> it = openerRead(() -> { throw failure; }, pool);
            assertBusy(() -> {
                Exception thrown = expectThrows(Exception.class, () -> {
                    Page page = it.tryAdvance();
                    if (page != null) {
                        page.releaseBlocks();
                    }
                });
                assertSame(failure, thrown);
            });
            it.close();
            Exception afterClose = expectThrows(Exception.class, it::tryAdvance);
            assertSame(failure, afterClose);
        } finally {
            pool.shutdownNow();
        }
    }

    private static CloseableIterator<Page> openerRead(StreamingParallelParsingCoordinator.StreamOpener opener, Executor executor)
        throws IOException {
        return openerRead(opener, executor, StreamingSegmentatorAdmission.unbounded());
    }

    private static CloseableIterator<Page> openerRead(
        StreamingParallelParsingCoordinator.StreamOpener opener,
        Executor executor,
        StreamingSegmentatorAdmission admission
    ) throws IOException {
        return StreamingParallelParsingCoordinator.parallelRead(
            new LineFormatReader(1024),
            opener,
            null,
            List.of("line"),
            50,
            4,
            executor,
            ErrorPolicy.STRICT,
            null,
            0L,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            null,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            StreamingParallelParsingCoordinator.WarningSinks.NONE,
            admission,
            NoopCircuitBreaker.INSTANCE,
            ExternalReadCounters.NOOP,
            null
        );
    }

    private static RecordSplitter neverBoundarySplitter(int maxRecordBytes) {
        return new RecordSplitter() {
            @Override
            public long findNextRecordBoundary(InputStream stream) {
                return -1;
            }

            @Override
            public int findLastRecordBoundary(byte[] buf, int offset, int length) {
                return -1;
            }

            @Override
            public int maxRecordBytes() {
                return maxRecordBytes;
            }
        };
    }

    private static RecordSplitter quoteAwareSplitter(int maxRecordBytes) {
        return new RecordSplitter() {
            @Override
            public long findNextRecordBoundary(InputStream stream) throws IOException {
                long consumed = 0;
                int first = stream.read();
                if (first == -1) {
                    return -1;
                }
                consumed++;
                if (consumed > maxRecordBytes) {
                    return RECORD_TOO_LARGE;
                }
                if (first == '\n') {
                    return consumed;
                }
                boolean inQuotes = first == '"';
                int b;
                while ((b = stream.read()) != -1) {
                    consumed++;
                    if (consumed > maxRecordBytes) {
                        return RECORD_TOO_LARGE;
                    }
                    if (inQuotes) {
                        if (b == '"') {
                            inQuotes = false;
                        }
                    } else if (b == '\n') {
                        return consumed;
                    }
                }
                return -1;
            }

            @Override
            public int findLastRecordBoundary(byte[] buf, int offset, int length) throws IOException {
                int lastBoundary = -1;
                int cumulative = 0;
                while (cumulative < length) {
                    long consumed = findNextRecordBoundary(new ByteArrayInputStream(buf, offset + cumulative, length - cumulative));
                    if (consumed == RECORD_TOO_LARGE) {
                        return lastBoundary >= 0 ? lastBoundary : (int) RECORD_TOO_LARGE;
                    }
                    if (consumed < 0) {
                        return lastBoundary;
                    }
                    cumulative += Math.toIntExact(consumed);
                    lastBoundary = offset + cumulative - 1;
                }
                return lastBoundary;
            }

            @Override
            public int maxRecordBytes() {
                return maxRecordBytes;
            }
        };
    }

    /**
     * A minimal format reader that treats each line as a record, producing one keyword block per page.
     * <p>
     * Tracks {@link #metadataCalls}, {@link #boundReadCalls}, and {@link #unboundReadCalls} per
     * <strong>root</strong> reader (the counters are aliased into every {@link #withSchema}
     * variant). Tests use these counters to assert that the coordinator infers schema once and
     * dispatches every parser-thread read to the schema-bound variant.
     */
    private static class LineFormatReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final long minSegment;
        private final List<DatasetField> resolvedSchema;
        final AtomicInteger metadataCalls;
        /** The schema this reader carried at its last {@link #metadata} call, shared with every {@code withSchema} copy. */
        final AtomicReference<List<DatasetField>> metadataSchema;
        /** The instance {@link #metadata} last ran on, shared with every {@code withSchema} copy. */
        final AtomicReference<LineFormatReader> metadataReader;
        final AtomicInteger closes = new AtomicInteger();
        final AtomicInteger boundReadCalls;
        final AtomicInteger unboundReadCalls;
        final List<FormatReadContext> seenContexts;
        /** What {@link #fileHeaderColumns} answers; {@code null} makes this a reader without a header line. */
        volatile List<String> headerColumns;
        /** When set, {@link #fileHeaderColumns} throws this instead of answering. */
        volatile RuntimeException headerFailure;

        LineFormatReader(long minSegment) {
            this(
                minSegment,
                null,
                new AtomicInteger(),
                new AtomicReference<>(),
                new AtomicReference<>(),
                new AtomicInteger(),
                new AtomicInteger(),
                Collections.synchronizedList(new ArrayList<>())
            );
        }

        private LineFormatReader(
            long minSegment,
            List<DatasetField> resolvedSchema,
            AtomicInteger metadataCalls,
            AtomicReference<List<DatasetField>> metadataSchema,
            AtomicReference<LineFormatReader> metadataReader,
            AtomicInteger boundReadCalls,
            AtomicInteger unboundReadCalls,
            List<FormatReadContext> seenContexts
        ) {
            this.minSegment = minSegment;
            this.resolvedSchema = resolvedSchema;
            this.metadataCalls = metadataCalls;
            this.metadataSchema = metadataSchema;
            this.metadataReader = metadataReader;
            this.boundReadCalls = boundReadCalls;
            this.unboundReadCalls = unboundReadCalls;
            this.seenContexts = seenContexts;
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return TestRecordSplitters.newlineSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return minSegment;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            metadataCalls.incrementAndGet();
            metadataSchema.set(resolvedSchema);
            metadataReader.set(this);
            List<DatasetField> schema = List.of(datasetColumn("line", DataType.KEYWORD, true));
            return new SimpleSourceMetadata(schema, formatName(), object.path().toString());
        }

        @Override
        public FormatReader withSchema(List<DatasetField> schema) {
            LineFormatReader bound = new LineFormatReader(
                minSegment,
                schema,
                metadataCalls,
                metadataSchema,
                metadataReader,
                boundReadCalls,
                unboundReadCalls,
                seenContexts
            );
            bound.headerColumns = headerColumns;
            return bound;
        }

        @Override
        public boolean readsHeaderLine() {
            return headerColumns != null;
        }

        @Override
        public List<String> fileHeaderColumns(StorageObject file) {
            if (headerFailure != null) {
                throw headerFailure;
            }
            return headerColumns;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            (resolvedSchema != null ? boundReadCalls : unboundReadCalls).incrementAndGet();
            seenContexts.add(context);
            InputStream stream = object.newStream();
            List<String> lines = new ArrayList<>();
            StringBuilder current = new StringBuilder();

            // Mirror the production behavior: skip a leading partial record only when the caller
            // has not guaranteed record-alignment (e.g. byte-range macro-splits). Streaming chunks
            // and segment-aligned splits set recordAligned=true, in which case the leading bytes
            // are a complete record.
            boolean skipFirst = context.firstSplit() == false && context.recordAligned() == false;

            int b;
            while ((b = stream.read()) != -1) {
                if (b == '\n') {
                    if (skipFirst) {
                        skipFirst = false;
                        current.setLength(0);
                        continue;
                    }
                    if (current.length() > 0) {
                        lines.add(current.toString());
                    }
                    current.setLength(0);
                } else {
                    current.append((char) b);
                }
            }
            if (current.length() > 0 && skipFirst == false) {
                lines.add(current.toString());
            }

            List<Page> pages = new ArrayList<>();
            int batchSize = context.batchSize();
            for (int start = 0; start < lines.size(); start += batchSize) {
                int end = Math.min(start + batchSize, lines.size());
                int count = end - start;
                try (var builder = TEST_BLOCK_FACTORY.newBytesRefBlockBuilder(count)) {
                    for (int i = start; i < end; i++) {
                        builder.appendBytesRef(new BytesRef(lines.get(i)));
                    }
                    pages.add(new Page(count, builder.build()));
                }
            }

            return new CloseableIterator<>() {
                int idx = 0;

                @Override
                public boolean hasNext() {
                    return idx < pages.size();
                }

                @Override
                public Page next() {
                    return pages.get(idx++);
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public String formatName() {
            return "line";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".txt");
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }
    }

    /**
     * Wraps {@link LineFormatReader} and blocks the parse of one chosen chunk index on a latch, so a test can
     * deterministically hold the consumer at the inter-chunk POISON gap. The chunk index is recovered from the
     * per-chunk storage path the coordinator synthesizes ({@code mem://chunk-<index>}). Gating survives
     * {@link #withSchema} (the coordinator swaps to the schema-bound reader after chunk 0), so a gated middle
     * chunk stays gated.
     */
    private static final class GatedLineFormatReader implements SegmentableFormatReader, NoConfigFormatReader {
        private final LineFormatReader delegate;
        private final int gatedChunkIndex;
        private final CountDownLatch gate;
        private final CountDownLatch gatedReached;

        GatedLineFormatReader(long minSegment, int gatedChunkIndex, CountDownLatch gate, CountDownLatch gatedReached) {
            this(new LineFormatReader(minSegment), gatedChunkIndex, gate, gatedReached);
        }

        private GatedLineFormatReader(LineFormatReader delegate, int gatedChunkIndex, CountDownLatch gate, CountDownLatch gatedReached) {
            this.delegate = delegate;
            this.gatedChunkIndex = gatedChunkIndex;
            this.gate = gate;
            this.gatedReached = gatedReached;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            if (chunkIndexOf(object) == gatedChunkIndex) {
                gatedReached.countDown();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted waiting on gate", e);
                }
            }
            return delegate.read(object, context);
        }

        private static int chunkIndexOf(StorageObject object) {
            String p = object.path().toString();
            int at = p.lastIndexOf("chunk-");
            if (at < 0) {
                return -1;
            }
            try {
                return Integer.parseInt(p.substring(at + "chunk-".length()));
            } catch (NumberFormatException e) {
                return -1;
            }
        }

        @Override
        public FormatReader withSchema(List<DatasetField> schema) {
            return new GatedLineFormatReader((LineFormatReader) delegate.withSchema(schema), gatedChunkIndex, gate, gatedReached);
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return delegate.rowPositionStrategy();
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return delegate.recordSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return delegate.minimumSegmentSize();
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return delegate.metadata(object);
        }

        @Override
        public String formatName() {
            return delegate.formatName();
        }

        @Override
        public List<String> fileExtensions() {
            return delegate.fileExtensions();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /** One attribute of a pinned schema, shaped like the ones a planner-settled schema carries. */
    private static DatasetField pinColumn(String name) {
        return datasetColumn(name, DataType.KEYWORD, true);
    }

    /**
     * Like {@link GatedLineFormatReader} but every chunk's parse waits on {@code gate}, so a test can
     * pin all pool buffers in flight and park the segmentator in {@code waitForRecycledBuffer}.
     */
    private static final class AllChunksGatedLineFormatReader implements SegmentableFormatReader, NoConfigFormatReader {
        private final LineFormatReader delegate;
        private final CountDownLatch gate;
        private final AtomicInteger parsersAtGate;

        AllChunksGatedLineFormatReader(long minSegment, CountDownLatch gate, AtomicInteger parsersAtGate) {
            this(new LineFormatReader(minSegment), gate, parsersAtGate);
        }

        private AllChunksGatedLineFormatReader(LineFormatReader delegate, CountDownLatch gate, AtomicInteger parsersAtGate) {
            this.delegate = delegate;
            this.gate = gate;
            this.parsersAtGate = parsersAtGate;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            parsersAtGate.incrementAndGet();
            try {
                gate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted waiting on gate", e);
            }
            return delegate.read(object, context);
        }

        @Override
        public FormatReader withSchema(List<DatasetField> schema) {
            return new AllChunksGatedLineFormatReader((LineFormatReader) delegate.withSchema(schema), gate, parsersAtGate);
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return delegate.rowPositionStrategy();
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return delegate.recordSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return delegate.minimumSegmentSize();
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return delegate.metadata(object);
        }

        @Override
        public String formatName() {
            return delegate.formatName();
        }

        @Override
        public List<String> fileExtensions() {
            return delegate.fileExtensions();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /**
     * {@link LineFormatReader} whose inferred schema is {@code columns} wide and which binds a settled schema by name,
     * the shape of a read over a wide headered file: chunk 0 captures the header names and binds the schema.
     */
    private static final class WideHeaderLineFormatReader implements SegmentableFormatReader, NoConfigFormatReader {
        private final LineFormatReader delegate;
        private final int columns;

        WideHeaderLineFormatReader(long minSegment, int columns) {
            this(new LineFormatReader(minSegment), columns);
        }

        private WideHeaderLineFormatReader(LineFormatReader delegate, int columns) {
            this.delegate = delegate;
            this.columns = columns;
        }

        private static String name(int column) {
            return "column_" + column;
        }

        /** What the coordinator charges for keeping the header names it captures from chunk 0. */
        static long headerNameBytes(int columns) {
            long bytes = 0;
            for (int c = 0; c < columns; c++) {
                bytes += HeapEstimates.stringBytes(name(c));
            }
            return bytes;
        }

        /** What the coordinator charges for keeping the header names and the bound schema. */
        static long retainedBytes(int columns) {
            long bytes = 0;
            for (int c = 0; c < columns; c++) {
                bytes += HeapEstimates.stringBytes(name(c)) + HeapEstimates.columnBytes(name(c).length());
            }
            return bytes;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            List<DatasetField> schema = new ArrayList<>(columns);
            for (int c = 0; c < columns; c++) {
                schema.add(datasetColumn(name(c), DataType.KEYWORD, true));
            }
            return new SimpleSourceMetadata(schema, formatName(), object.path().toString());
        }

        @Override
        public boolean readsHeaderLine() {
            return true;
        }

        @Override
        public List<String> fileHeaderColumns(StorageObject file) {
            List<String> names = new ArrayList<>(columns);
            for (int c = 0; c < columns; c++) {
                names.add(name(c));
            }
            return names;
        }

        @Override
        public FormatReader withSchema(List<DatasetField> schema) {
            return new WideHeaderLineFormatReader((LineFormatReader) delegate.withSchema(schema), columns);
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            return delegate.read(object, context);
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return delegate.rowPositionStrategy();
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return delegate.recordSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return delegate.minimumSegmentSize();
        }

        @Override
        public String formatName() {
            return delegate.formatName();
        }

        @Override
        public List<String> fileExtensions() {
            return delegate.fileExtensions();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /**
     * A format reader whose boundary scanner never reports a boundary — models a quoting-rule
     * regression that would otherwise drive the segmentator's grow loop unbounded. Used to verify the
     * grow-loop bound fails fast.
     */
    private static class NeverBoundaryFormatReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final long minSegment;

        NeverBoundaryFormatReader(long minSegment) {
            this.minSegment = minSegment;
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return neverBoundarySplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return minSegment;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            List<DatasetField> schema = List.of(datasetColumn("line", DataType.KEYWORD, true));
            return new SimpleSourceMetadata(schema, formatName(), object.path().toString());
        }

        @Override
        public FormatReader withSchema(List<DatasetField> schema) {
            return this;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            return new CloseableIterator<>() {
                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public Page next() {
                    throw new java.util.NoSuchElementException();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public String formatName() {
            return "never-boundary";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".nb");
        }

        @Override
        public void close() {}
    }

    /**
     * Wraps {@link LineFormatReader} so each chunk's iterator publishes a per-chunk
     * {@code _stats.*} contribution via {@link ExternalStatsCapture#record} on natural EOF — same
     * close-hook pattern as the production CSV / NDJSON chunk paths. Used by
     * {@link #testParallelReadPropagatesPerChunkPartialsToSink} to observe whether streaming
     * parallel-parsing worker threads can reach a bound sink. Publishes under a fixed
     * {@code path} (not the per-chunk synthetic path the coordinator constructs) so the test can
     * key into the sink by a known string.
     */
    private static class StatsPublishingLineReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final LineFormatReader delegate;
        private final String path;
        /** Every chunk object's mtime as the reader received it, so a test can see the stamp and not just the probe. */
        @Nullable
        private final List<Instant> chunkMtimes;

        StatsPublishingLineReader(long minSegment, String path) {
            this(new LineFormatReader(minSegment), path, null);
        }

        StatsPublishingLineReader(long minSegment, String path, @Nullable List<Instant> chunkMtimes) {
            this(new LineFormatReader(minSegment), path, chunkMtimes);
        }

        private StatsPublishingLineReader(LineFormatReader delegate, String path, @Nullable List<Instant> chunkMtimes) {
            this.delegate = delegate;
            this.path = path;
            this.chunkMtimes = chunkMtimes;
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return delegate.recordSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return delegate.minimumSegmentSize();
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return delegate.metadata(object);
        }

        @Override
        public FormatReader withSchema(List<DatasetField> schema) {
            // Streaming coordinator swaps `reader` for the result; keep the publishing wrapper so
            // post-inference chunk reads still record under `path`.
            LineFormatReader bound = (LineFormatReader) delegate.withSchema(schema);
            return new StatsPublishingLineReader(bound, path, chunkMtimes);
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            if (chunkMtimes != null) {
                chunkMtimes.add(object.lastModified());
            }
            return wrapPublishing(delegate.read(object, context), context);
        }

        CloseableIterator<Page> wrapPublishing(CloseableIterator<Page> inner, FormatReadContext context) {
            boolean chunkMode = context.recordAligned();
            return new CloseableIterator<>() {
                long rowsEmitted = 0;
                boolean naturallyExhausted = false;

                @Override
                public boolean hasNext() {
                    if (inner.hasNext()) {
                        return true;
                    }
                    naturallyExhausted = true;
                    return false;
                }

                @Override
                public Page next() {
                    Page p = inner.next();
                    rowsEmitted += p.getPositionCount();
                    return p;
                }

                @Override
                public void close() throws IOException {
                    try {
                        inner.close();
                    } finally {
                        if (naturallyExhausted) {
                            Map<String, Object> stats = new HashMap<>();
                            stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, rowsEmitted);
                            if (chunkMode) {
                                stats.put(ExternalStats.PARTIAL_CHUNK_KEY, Boolean.TRUE);
                            }
                            ExternalStatsCapture.record(path, stats);
                        }
                    }
                }
            };
        }

        @Override
        public String formatName() {
            return "test-stats-publishing-streaming-line";
        }

        @Override
        public List<String> fileExtensions() {
            return delegate.fileExtensions();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /**
     * A format reader that fails after reading a configured number of lines.
     */
    private static class FailingFormatReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final int failAfterLines;
        private final long minSegment;

        FailingFormatReader(int failAfterLines, long minSegment) {
            this.failAfterLines = failAfterLines;
            this.minSegment = minSegment;
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return TestRecordSplitters.newlineSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return minSegment;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            // Return a non-null schema so the coordinator's first-chunk inference does not
            // mask the injected parser failure being tested here.
            return new SimpleSourceMetadata(List.of(datasetColumn("line", DataType.KEYWORD, true)), formatName(), object.path().toString());
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            InputStream stream = object.newStream();
            int lineCount = 0;
            int b;
            while ((b = stream.read()) != -1) {
                if (b == '\n') {
                    lineCount++;
                    if (lineCount >= failAfterLines) {
                        throw new IOException("injected failure after " + failAfterLines + " lines");
                    }
                }
            }
            return new CloseableIterator<>() {
                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public Page next() {
                    throw new java.util.NoSuchElementException();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public String formatName() {
            return "failing";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of();
        }

        @Override
        public void close() {}
    }

    /**
     * A format reader that supports {@code "}-quoted multi-line fields, modelling the CSV case
     * where a {@code \n} inside {@code "..."} is part of the field value, not a record boundary.
     * <p>
     * The format is trivial: each record is one "field" terminated by {@code \n}. If the field
     * starts with {@code "}, the record ends at the closing {@code "} followed by {@code \n}
     * (embedded {@code \n} are literal). {@link #recordSplitter} mirrors this quoting
     * convention so the streaming coordinator splits chunks at real record boundaries.
     * <p>
     * <b>Limitation:</b> escaped quotes ({@code ""}) are not handled; {@code "} is treated as a
     * simple open/close toggle. This is sufficient for testing the coordinator's chunk-splitting
     * logic but does not model full RFC 4180 quoting.
     */
    private static class QuoteAwareLineFormatReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final long minSegment;
        private final List<DatasetField> resolvedSchema;

        QuoteAwareLineFormatReader(long minSegment) {
            this(minSegment, null);
        }

        private QuoteAwareLineFormatReader(long minSegment, List<DatasetField> resolvedSchema) {
            this.minSegment = minSegment;
            this.resolvedSchema = resolvedSchema;
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return quoteAwareSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return minSegment;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            List<DatasetField> schema = List.of(datasetColumn("line", DataType.KEYWORD, true));
            return new SimpleSourceMetadata(schema, formatName(), object.path().toString());
        }

        @Override
        public FormatReader withSchema(List<DatasetField> schema) {
            return new QuoteAwareLineFormatReader(minSegment, schema);
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            InputStream stream = object.newStream();
            List<String> records = new ArrayList<>();
            StringBuilder current = new StringBuilder();
            boolean inQuotes = false;

            int b;
            while ((b = stream.read()) != -1) {
                char c = (char) b;
                if (inQuotes) {
                    if (c == '"') {
                        inQuotes = false;
                    } else {
                        current.append(c);
                    }
                } else if (c == '"' && current.length() == 0) {
                    inQuotes = true;
                } else if (c == '\n') {
                    if (current.length() > 0) {
                        records.add(current.toString());
                    }
                    current.setLength(0);
                } else {
                    current.append(c);
                }
            }
            if (current.length() > 0) {
                records.add(current.toString());
            }

            List<Page> pages = new ArrayList<>();
            int batchSize = context.batchSize();
            for (int start = 0; start < records.size(); start += batchSize) {
                int end = Math.min(start + batchSize, records.size());
                int count = end - start;
                try (var builder = TEST_BLOCK_FACTORY.newBytesRefBlockBuilder(count)) {
                    for (int i = start; i < end; i++) {
                        builder.appendBytesRef(new BytesRef(records.get(i)));
                    }
                    pages.add(new Page(count, builder.build()));
                }
            }

            return new CloseableIterator<>() {
                int idx = 0;

                @Override
                public boolean hasNext() {
                    return idx < pages.size();
                }

                @Override
                public Page next() {
                    return pages.get(idx++);
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public String formatName() {
            return "quote-aware-line";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".txt");
        }

        @Override
        public void close() {}
    }

    private static final class PeakTrackingBreaker extends LimitedBreaker {
        private final AtomicLong peak = new AtomicLong();

        PeakTrackingBreaker() {
            super("streaming-fill", ByteSizeValue.ofMb(64));
        }

        long peakUsed() {
            return peak.get();
        }

        private void recordPeak() {
            peak.updateAndGet(p -> Math.max(p, getUsed()));
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            super.addEstimateBytesAndMaybeBreak(bytes, label);
            recordPeak();
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            super.addWithoutBreaking(bytes);
            recordPeak();
        }
    }

    private static class KnownLengthBytesObject extends AbstractTestStorageObject {
        private final byte[] data;
        private final long knownLength;
        private final StoragePath path = StoragePath.of("mem://fill-hint");

        KnownLengthBytesObject(byte[] data, long knownLength) {
            this.data = data;
            this.knownLength = knownLength;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            int len = length == StorageObject.READ_TO_END ? data.length - (int) position : (int) length;
            return new ByteArrayInputStream(data, (int) position, len);
        }

        @Override
        public long length() {
            return data.length;
        }

        @Override
        public long knownLength() {
            return knownLength;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }
    }

    private static final class CountingKnownLengthBytesObject extends KnownLengthBytesObject {
        final List<ReadCallCountingStream> opens = new ArrayList<>();

        CountingKnownLengthBytesObject(byte[] data) {
            super(data, data.length);
        }

        @Override
        public InputStream newStream() {
            ReadCallCountingStream counting = new ReadCallCountingStream(super.newStream());
            opens.add(counting);
            return counting;
        }
    }

    /**
     * S3/HTTP body: {@code available()} is 0 and bulk {@code read} may short-return. Single-byte
     * {@code read()} is uncapped so JDK gzip header/trailer byte reads keep leftover math.
     * {@code MAX_READ = 256} is not a concat lock ({@code n} can exceed 26).
     */
    private static final class HttpLikeKnownLengthBytesObject extends KnownLengthBytesObject {
        static final int MAX_READ = 256;

        HttpLikeKnownLengthBytesObject(byte[] data, long knownLength) {
            super(data, knownLength);
        }

        @Override
        public InputStream newStream() {
            return new FilterInputStream(super.newStream()) {
                @Override
                public int available() {
                    return 0;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    return super.read(b, off, Math.min(len, MAX_READ));
                }
            };
        }
    }

    private static final class ReadCallCountingStream extends FilterInputStream {
        int singleByteReads;
        int lastSingleByte = Integer.MIN_VALUE;
        long bytesRead;

        ReadCallCountingStream(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            int b = in.read();
            singleByteReads++;
            lastSingleByte = b;
            if (b >= 0) {
                bytesRead++;
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = in.read(b, off, len);
            if (n > 0) {
                bytesRead += n;
            }
            return n;
        }

        @Override
        public long skip(long n) throws IOException {
            long skipped = in.skip(n);
            if (skipped > 0) {
                bytesRead += skipped;
            }
            return skipped;
        }
    }

    /** A source whose mtime probe throws — pins that the memo holds the failure rather than retrying it. */
    private static final class FailingMtimeStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;

        FailingMtimeStorageObject(String path) {
            this.path = StoragePath.of(path);
        }

        @Override
        public InputStream newStream() {
            throw new UnsupportedOperationException();
        }

        @Override
        public InputStream newStream(long position, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long length() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Instant lastModified() throws IOException {
            // Quotes the location back, as a storage SDK's own error does -- which is why the give-up log
            // attaches no throwable.
            throw new IOException("this store serves no last-modified: " + path);
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }
    }

    /**
     * Path + mtime, and a {@code close()} that fails. Every streaming read closes the storage object on its
     * way out, so this makes the close warning fire on an otherwise ordinary read.
     */
    private static final class FailingCloseStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;

        FailingCloseStorageObject(String path) {
            this.path = StoragePath.of(path);
        }

        @Override
        public InputStream newStream() {
            throw new UnsupportedOperationException();
        }

        @Override
        public InputStream newStream(long position, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long length() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Instant lastModified() {
            return MTIME_PROBE_INSTANT;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public void close() throws IOException {
            // Carries no location: the warning attaches this throwable in full, so a signature in its message
            // would be the store's own leak rather than the call site's.
            throw new IOException("this store cannot close");
        }
    }

    /** Path + mtime only — bytes come from the decompressed stream, not this object. */
    private static final class TestFileStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final Instant mtime;

        TestFileStorageObject(String path, Instant mtime) {
            this.path = StoragePath.of(path);
            this.mtime = mtime;
        }

        @Override
        public InputStream newStream() {
            throw new UnsupportedOperationException();
        }

        @Override
        public InputStream newStream(long position, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long length() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Instant lastModified() {
            return mtime;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }
    }

    /**
     * Wraps the production zstd decoder so a cross-thread {@code close()} during {@code read()}
     * is visible without calling native close while the segmentator is still in decompress
     * (that would be the use-after-free this fixture exists to catch).
     */
    private static final class ThreadSensitiveZstdCodec implements DecompressionCodec {
        private final ZstdDecompressionCodec inner = new ZstdDecompressionCodec();
        final AtomicReference<Thread> decoderCloseThread = new AtomicReference<>();
        final AtomicBoolean closedWhileRead = new AtomicBoolean();

        @Override
        public String name() {
            return inner.name();
        }

        @Override
        public List<String> extensions() {
            return inner.extensions();
        }

        @Override
        public InputStream decompress(InputStream raw) throws IOException {
            return wrap(inner.decompress(raw));
        }

        @Override
        public InputStream decompress(InputStream raw, CircuitBreaker breaker) throws IOException {
            return wrap(inner.decompress(raw, breaker));
        }

        private InputStream wrap(InputStream decompressed) {
            return new FilterInputStream(decompressed) {
                volatile boolean inRead;

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    inRead = true;
                    try {
                        return super.read(b, off, len);
                    } finally {
                        inRead = false;
                    }
                }

                @Override
                public void close() throws IOException {
                    decoderCloseThread.set(Thread.currentThread());
                    if (inRead) {
                        closedWhileRead.set(true);
                        return;
                    }
                    super.close();
                }
            };
        }
    }
}
