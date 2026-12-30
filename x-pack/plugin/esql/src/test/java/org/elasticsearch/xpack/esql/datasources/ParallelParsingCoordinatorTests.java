/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.logging.log4j.Level;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStatsCapture;
import org.elasticsearch.xpack.esql.datasources.cache.StatsCapturingIterator;
import org.elasticsearch.xpack.esql.datasources.cache.StripeStatsHarvester;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.BufferingPageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;
import org.hamcrest.Matchers;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;

public class ParallelParsingCoordinatorTests extends ESTestCase {

    private static final List<DatasetField> SCHEMA = List.of(datasetColumn("line", DataType.KEYWORD, true));

    public void testComputeSegmentsSimple() throws IOException {
        String content = "line1\nline2\nline3\nline4\nline5\nline6\n";
        StorageObject obj = new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
        NewlineSegmentableReader reader = new NewlineSegmentableReader(1);

        List<long[]> segments = ParallelParsingCoordinator.computeSegments(reader, obj, content.length(), 3, 1);

        assertTrue("Should have multiple segments", segments.size() > 1);

        long totalCoverage = 0;
        for (long[] seg : segments) {
            totalCoverage += seg[1];
        }
        assertEquals("Segments must cover entire file", content.length(), totalCoverage);

        for (int i = 1; i < segments.size(); i++) {
            assertEquals("Segments must be contiguous", segments.get(i - 1)[0] + segments.get(i - 1)[1], segments.get(i)[0]);
        }
    }

    public void testComputeSegmentsSmallFile() throws IOException {
        String content = "ab\n";
        StorageObject obj = new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
        NewlineSegmentableReader reader = new NewlineSegmentableReader(64 * 1024);

        List<long[]> segments = ParallelParsingCoordinator.computeSegments(reader, obj, content.length(), 4, 64 * 1024);

        assertEquals("Small file should produce single segment", 1, segments.size());
        assertEquals(0, segments.get(0)[0]);
        assertEquals(content.length(), segments.get(0)[1]);
    }

    /**
     * A record longer than the probe window costs only its own split: the probe at its offset yields no boundary,
     * so the spans either side of it merge into one, but the walk resumes a window on and the probes after the
     * record find boundaries normally. Coverage is preserved exactly, and the long record is contained in one
     * segment that spans it without stopping in-node parallelism for the rest of the file.
     * <p>
     * The window a segment probe opens is the record cap, so outrunning it means outrunning the cap. The cap is
     * lowered here to reach that without a multi-megabyte record.
     */
    public void testARecordLongerThanTheProbeWindowCostsOnlyItsOwnSegment() throws IOException {
        String row = "0123456789,0123456789,012345678\n";
        long minSegment = 512 * 1024;
        // Parallelism high enough that fileLength / parallelism falls under minSegment, which pins the stride to
        // minSegment.
        int parallelism = 64;
        int maxRecordBytes = Math.toIntExact(minSegment);
        // Place the long record at exactly two strides in so the probe at that offset lands on the record start
        // and cannot reach its end within the cap.
        long longRecordStart = 2 * minSegment;
        int longRecordBytes = maxRecordBytes + 128 * 1024;

        StringBuilder text = new StringBuilder();
        while (text.length() < longRecordStart) {
            text.append(row);
        }
        assertEquals("rows must tile up to the long record exactly", longRecordStart, text.length());
        text.append("x".repeat(longRecordBytes - 1)).append('\n');
        while (text.length() < longRecordStart + longRecordBytes + 2 * minSegment) {
            text.append(row);
        }
        byte[] payload = text.toString().getBytes(StandardCharsets.UTF_8);

        List<long[]> segments = ParallelParsingCoordinator.computeSegments(
            new NewlineSegmentableReader(minSegment),
            new InMemoryStorageObject(payload),
            payload.length,
            parallelism,
            minSegment,
            maxRecordBytes
        );

        // The probe at the long record's stride yields nothing; the spans either side merge into one larger
        // segment, but the walk continues and the probes past the record still find boundaries.
        assertThat("the walk continues past the long record", segments.size(), Matchers.greaterThan(2));

        long covered = 0;
        for (long[] segment : segments) {
            covered += segment[1];
        }
        assertEquals("segments must still tile the file", payload.length, covered);
        for (long[] segment : segments) {
            assertTrue(
                "segment at " + segment[0] + " must start on a record",
                segment[0] == 0 || payload[Math.toIntExact(segment[0]) - 1] == '\n'
            );
        }

        long longRecordEnd = longRecordStart + longRecordBytes;
        boolean longRecordInOneSeg = false;
        for (long[] segment : segments) {
            long segStart = segment[0];
            long segEnd = segStart + segment[1];
            if (segStart <= longRecordStart && segEnd >= longRecordEnd) {
                longRecordInOneSeg = true;
                break;
            }
        }
        assertTrue("the long record must be fully contained in one segment", longRecordInOneSeg);

        // The same payload length without the long record segments further (its probe yields nothing, merging
        // the spans either side), so the reduction above is the record's doing and not the stride arithmetic's.
        byte[] shortRowsOnly = row.repeat(payload.length / row.length()).getBytes(StandardCharsets.UTF_8);
        assertEquals(payload.length, shortRowsOnly.length);
        List<long[]> unobstructed = ParallelParsingCoordinator.computeSegments(
            new NewlineSegmentableReader(minSegment),
            new InMemoryStorageObject(shortRowsOnly),
            shortRowsOnly.length,
            parallelism,
            minSegment,
            maxRecordBytes
        );
        assertThat("a file of short rows segments further", unobstructed.size(), Matchers.greaterThan(segments.size()));
    }

    /**
     * Records that fit in a segment are segmented on, however wide they are. Segmentation bounds its probes by
     * the record cap rather than by the width split discovery configures, because probes here sit one segment
     * apart and so cannot read more than the split this node is about to parse in full. A record wider than that
     * configured width would otherwise resolve no boundary at all and collapse the split onto one parsing thread.
     */
    public void testRecordsWiderThanTheDiscoveryWindowStillSegment() throws IOException {
        int recordBytes = 300 * 1024;
        int records = 8;
        int parallelism = 4;
        long stride = (long) recordBytes * records / parallelism;
        assertThat(
            "the records must outrun the width split discovery would use, or the fix under test is not exercised",
            (long) recordBytes,
            Matchers.greaterThan(RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW)
        );
        assertThat("and must still fit in a segment, or no window could split them", (long) recordBytes, Matchers.lessThan(stride));

        StringBuilder text = new StringBuilder();
        for (int i = 0; i < records; i++) {
            text.append("x".repeat(recordBytes - 1)).append('\n');
        }
        byte[] payload = text.toString().getBytes(StandardCharsets.UTF_8);

        // Every probe offset is a whole number of records in, so each one lands on a record start and has to
        // read that entire record to reach a newline. That is what makes the record width the binding term.
        List<long[]> segments = ParallelParsingCoordinator.computeSegments(
            new NewlineSegmentableReader(1),
            new InMemoryStorageObject(payload),
            payload.length,
            parallelism,
            1
        );

        assertEquals("every probe must resolve, giving one segment per probe plus the first", parallelism, segments.size());
        long covered = 0;
        for (long[] segment : segments) {
            covered += segment[1];
            assertTrue(
                "segment at " + segment[0] + " must start on a record",
                segment[0] == 0 || payload[Math.toIntExact(segment[0]) - 1] == '\n'
            );
        }
        assertEquals("segments must tile the file", payload.length, covered);
    }

    /**
     * Records wider than a segment are segmented on too, one segment per record. A walk at blind grid offsets
     * cannot do this: its window is capped at the stride so that one probe cannot read into the next probe's
     * offset, and an offset inside a record wider than a stride never reaches that record's terminator. Here
     * every record is two strides long, so every offset either sits a full stride short of a terminator or a
     * stride and a half, and a blind grid resolves none of them at all: the whole split collapses onto one
     * parsing thread. Resuming each probe from the last boundary lifts the stride cap and recovers every one.
     */
    public void testRecordsWiderThanASegmentStillSegment() throws IOException {
        int recordBytes = 64 * 1024;
        int records = 16;
        int parallelism = 32;
        long fileLength = (long) recordBytes * records;
        long stride = fileLength / parallelism;
        assertThat(
            "the records must outrun a segment, or the walk under test is not exercised",
            (long) recordBytes,
            Matchers.greaterThan(stride)
        );

        StringBuilder text = new StringBuilder();
        for (int i = 0; i < records; i++) {
            text.append("x".repeat(recordBytes - 1)).append('\n');
        }
        byte[] payload = text.toString().getBytes(StandardCharsets.UTF_8);
        assertEquals(fileLength, payload.length);

        List<long[]> segments = ParallelParsingCoordinator.computeSegments(
            new NewlineSegmentableReader(1),
            new InMemoryStorageObject(payload),
            payload.length,
            parallelism,
            1
        );

        assertEquals("a record this wide still admits one segment each", records, segments.size());
        long covered = 0;
        for (long[] segment : segments) {
            covered += segment[1];
            assertTrue(
                "segment at " + segment[0] + " must start on a record",
                segment[0] == 0 || payload[Math.toIntExact(segment[0]) - 1] == '\n'
            );
        }
        assertEquals("segments must tile the file", payload.length, covered);
    }

    /**
     * A cancelled read fails before the strided walk's first stream. The supplier is the ambient
     * {@link StorageRetryCancellation} scope: installing a nested one would replace the read's live signal.
     * The reason names the read phase, not split discovery: this walk segments a split the node is about to parse.
     */
    public void testComputeSegmentsAlreadyCancelledDispatchesNoStridedProbe() {
        byte[] payload = "line1\nline2\nline3\nline4\nline5\nline6\n".getBytes(StandardCharsets.UTF_8);
        AtomicInteger opens = new AtomicInteger();
        StorageObject obj = new InMemoryStorageObject(payload) {
            @Override
            public InputStream newStream(long position, long length) {
                opens.incrementAndGet();
                return super.newStream(position, length);
            }
        };

        TaskCancelledException thrown = expectThrows(
            TaskCancelledException.class,
            () -> StorageRetryCancellation.runWithCancellation(
                () -> true,
                () -> ParallelParsingCoordinator.computeSegments(new NewlineSegmentableReader(1), obj, payload.length, 3, 1)
            )
        );
        assertEquals(RecordBoundaryProbe.READ_CANCELLED_MESSAGE, thrown.getMessage());
        assertEquals("a cancel already true must not open a strided probe", 0, opens.get());
    }

    public void testComputeSegmentsCancelAfterTheFirstStridedProbeDispatchesNoMore() {
        byte[] payload = "line1\nline2\nline3\nline4\nline5\nline6\n".getBytes(StandardCharsets.UTF_8);
        AtomicInteger opens = new AtomicInteger();
        AtomicBoolean cancelled = new AtomicBoolean();
        StorageObject obj = new InMemoryStorageObject(payload) {
            @Override
            public InputStream newStream(long position, long length) {
                opens.incrementAndGet();
                cancelled.set(true);
                return super.newStream(position, length);
            }
        };

        TaskCancelledException thrown = expectThrows(
            TaskCancelledException.class,
            () -> StorageRetryCancellation.runWithCancellation(
                cancelled::get,
                () -> ParallelParsingCoordinator.computeSegments(new NewlineSegmentableReader(1), obj, payload.length, 3, 1)
            )
        );
        assertEquals(RecordBoundaryProbe.READ_CANCELLED_MESSAGE, thrown.getMessage());
        assertEquals("probes after the first must not read", 1, opens.get());
    }

    /**
     * The proven walk checks cancel after each step, so a signal that is already true still opens the first
     * stream and then fails rather than walking the rest of the file.
     */
    public void testComputeSegmentsAlreadyCancelledStopsTheProvenWalk() {
        byte[] payload = "id,name\n1,\"a\"\n2,\"b\"\n3,\"c\"\n4,\"d\"\n5,\"e\"\n6,\"f\"\n".getBytes(StandardCharsets.UTF_8);
        AtomicInteger opens = new AtomicInteger();
        StorageObject obj = new InMemoryStorageObject(payload) {
            @Override
            public InputStream newStream(long position, long length) {
                opens.incrementAndGet();
                return super.newStream(position, length);
            }
        };
        CsvFormatReader csvReader = (CsvFormatReader) new CsvFormatReader(blockFactory()).withConfig(Map.of("multiline_fields", true));

        TaskCancelledException thrown = expectThrows(
            TaskCancelledException.class,
            () -> StorageRetryCancellation.runWithCancellation(
                () -> true,
                () -> ParallelParsingCoordinator.computeSegments(csvReader, obj, payload.length, 4, 1)
            )
        );
        assertEquals(RecordBoundaryProbe.READ_CANCELLED_MESSAGE, thrown.getMessage());
        assertEquals("the proven walk must stop after the step that sees cancel", 1, opens.get());
    }

    /**
     * Quote-free quoted-mode CSV cannot prove a boundary at a mid-file offset, so segmentation falls through
     * to {@link RecordSplitter#findRecordStartAtOrAfter}. A cancel observed there must still name the read,
     * not split discovery: testers treated the leftover discovery phrase as a phase signal it was not.
     */
    public void testComputeSegmentsCancelDuringCsvRecordProbeDoesNotNameDiscovery() {
        byte[] payload = ("x".repeat(128 * 1024 - 1) + "\n").getBytes(StandardCharsets.UTF_8);
        AtomicInteger opens = new AtomicInteger();
        StorageObject obj = new InMemoryStorageObject(payload) {
            @Override
            public InputStream newStream(long position, long length) {
                opens.incrementAndGet();
                return super.newStream(position, length);
            }
        };
        CsvFormatReader csvReader = (CsvFormatReader) new CsvFormatReader(blockFactory()).withConfig(Map.of("multiline_fields", true));

        TaskCancelledException thrown = expectThrows(
            TaskCancelledException.class,
            () -> StorageRetryCancellation.runWithCancellation(
                () -> true,
                () -> ParallelParsingCoordinator.computeSegments(csvReader, obj, payload.length, 4, 1)
            )
        );
        assertEquals(RecordBoundaryProbe.READ_CANCELLED_MESSAGE, thrown.getMessage());
        assertFalse("cancel during a CSV record probe must not look like split discovery", thrown.getMessage().contains("split discovery"));
        assertThat("the exact-walk fallback must have opened a stream", opens.get(), Matchers.greaterThan(0));
    }

    public void testComputeSegmentsAlignsToBoundaries() throws IOException {
        String content = "aaaa\nbbbb\ncccc\ndddd\n";
        StorageObject obj = new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
        NewlineSegmentableReader reader = new NewlineSegmentableReader(1);

        List<long[]> segments = ParallelParsingCoordinator.computeSegments(reader, obj, content.length(), 2, 1);

        for (int i = 1; i < segments.size(); i++) {
            long offset = segments.get(i)[0];
            byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
            assertTrue("Segment boundary at " + offset + " should follow a newline", offset == 0 || bytes[(int) offset - 1] == '\n');
        }
    }

    /**
     * Proves {@link ParallelParsingCoordinator#computeSegments} on a pooled remote backend opens each short-row
     * probe at {@link RecordBoundaryProbe#INITIAL_ADVANCING_PROBE_WINDOW} (128 KiB) and drains cleanly without
     * aborting the underlying stream.
     */
    public void testComputeSegmentsShortRecordDrainsAtInitialWindow() throws IOException {
        BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();

        StringBuilder csv = new StringBuilder("id,name\n");
        while (csv.length() < 3 * 1024 * 1024) {
            csv.append(csv.length()).append(",value\n");
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        long fileLength = payload.length;

        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject delegate = DrainSimulatingStorageObject.create(payload, tracking);
        List<Long> openedLengths = new ArrayList<>();
        StorageObject object = new RangeStorageObject(delegate, 0, fileLength) {
            @Override
            public InputStream newStream(long position, long length) throws IOException {
                openedLengths.add(length);
                return super.newStream(position, length);
            }
        };

        // Plain mode: the drain contract is format-agnostic, but computeSegments now refuses non-strided
        // splitters (default/quoted CSV), which are read whole-file instead. Plain CSV keeps strided probing.
        SegmentableFormatReader csvReader = (SegmentableFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("mode", "plain"));
        List<long[]> segments = ParallelParsingCoordinator.computeSegments(
            csvReader,
            object,
            fileLength,
            4,
            csvReader.minimumSegmentSize()
        );

        assertThat("expected multiple parse segments", segments.size(), Matchers.greaterThan(1));
        assertThat(
            "expected at least one probe open per emitted boundary",
            openedLengths.size(),
            Matchers.greaterThanOrEqualTo(segments.size() - 1)
        );
        for (long opened : openedLengths) {
            assertEquals(
                "short-row remote probe must open INITIAL_ADVANCING_PROBE_WINDOW",
                RecordBoundaryProbe.INITIAL_ADVANCING_PROBE_WINDOW,
                opened
            );
        }
        assertEquals("short-row remote probes at MAX_DRAIN_BYTES must drain rather than abort", 0, tracking.abortCalls.get());
        assertThat(
            "short-row segment probes must consume at most INITIAL_ADVANCING_PROBE_WINDOW per probe; consumed "
                + tracking.bytesConsumed.get()
                + " of "
                + fileLength
                + " bytes across "
                + openedLengths.size()
                + " probes",
            tracking.bytesConsumed.get(),
            Matchers.lessThanOrEqualTo((long) openedLengths.size() * RecordBoundaryProbe.INITIAL_ADVANCING_PROBE_WINDOW)
        );
    }

    /**
     * Proves local {@code file://} probes skip the {@link RecordBoundaryProbe#MAX_DRAIN_BYTES} drain and
     * read only the splitter's 8 KiB buffer, while pooled remote schemes still drain for connection reuse.
     */
    public void testAdvancingBoundariesLocalFileDoesNotDrainPastSplitterBuffer() throws IOException {
        StringBuilder csv = new StringBuilder("id,val,tag\n");
        long row = 0L;
        while (csv.length() < 5 * 1024 * 1024) {
            csv.append(row).append(',').append(row * 3L).append(',').append(row % 97L).append('\n');
            row++;
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        AtomicLong bytesRead = new AtomicLong();
        List<Long> openedLengths = new ArrayList<>();
        StoragePath localPath = StoragePath.of("file:///tmp/test.csv");
        StorageObject localObject = new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                return newStream(0, payload.length);
            }

            @Override
            public InputStream newStream(long position, long length) {
                openedLengths.add(length);
                InputStream in = new ByteArrayInputStream(payload, (int) position, (int) length);
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        int b = in.read();
                        if (b >= 0) {
                            bytesRead.incrementAndGet();
                        }
                        return b;
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        int n = in.read(b, off, len);
                        if (n > 0) {
                            bytesRead.addAndGet(n);
                        }
                        return n;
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
                return localPath;
            }
        };

        assertFalse(RecordBoundaryProbe.drainsForConnectionReuse(localObject));
        DrainSimulatingStorageObject.Tracking s3Tracking = new DrainSimulatingStorageObject.Tracking();
        assertTrue(RecordBoundaryProbe.drainsForConnectionReuse(DrainSimulatingStorageObject.create(payload, s3Tracking)));

        BlockFactory bf = blockFactory();
        SegmentableFormatReader csvReader = (SegmentableFormatReader) new CsvFormatReader(bf).withConfig(Map.of("mode", "plain"));
        List<Long> boundaries = RecordBoundaryProbe.advancingBoundaries(
            csvReader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES),
            localObject,
            payload.length,
            1024L * 1024L,
            csvReader.minimumSegmentSize(),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            RecordBoundaryProbe.READ_CANCELLED_MESSAGE
        );
        int probes = boundaries.size() - 1;
        assertThat("expected multiple boundary probes", probes, Matchers.greaterThanOrEqualTo(2));
        assertEquals(probes, openedLengths.size());
        for (int i = 0; i < openedLengths.size(); i++) {
            long expectedPos = (i + 1L) * 1024L * 1024L;
            long expectedWindow = RecordBoundaryProbe.probeWindow(
                expectedPos,
                payload.length,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
            );
            assertEquals("local file probe should not cap window to drain threshold", expectedWindow, openedLengths.get(i).longValue());
        }
        assertThat(
            "local file probes must stop at the splitter's 8 KiB buffer instead of draining 128 KiB; read "
                + bytesRead.get()
                + " bytes across "
                + probes
                + " probes",
            bytesRead.get(),
            Matchers.lessThanOrEqualTo((long) probes * 8L * 1024L)
        );
    }

    /**
     * Proves {@link RecordBoundaryProbe#advancingBoundaries} starts at {@link RecordBoundaryProbe#MAX_DRAIN_BYTES}
     * (128 KiB) rather than requesting the full {@code maxRecordBytes} (1 MiB) per boundary on typical short-row CSVs.
     */
    public void testAdvancingBoundariesSmallProbeBytesOn25MiBCsv() throws IOException {
        StringBuilder csv = new StringBuilder("id,val,tag\n");
        long row = 0L;
        while (csv.length() < 25 * 1024 * 1024) {
            csv.append(row).append(',').append(row * 3L).append(',').append(row % 97L).append('\n');
            row++;
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        AtomicLong requestedBytes = new AtomicLong();
        StorageObject object = new InMemoryStorageObject(payload) {
            @Override
            public InputStream newStream(long position, long length) {
                requestedBytes.addAndGet(length);
                return super.newStream(position, length);
            }
        };
        BlockFactory bf = blockFactory();
        SegmentableFormatReader csvReader = (SegmentableFormatReader) new CsvFormatReader(bf).withConfig(Map.of("mode", "plain"));
        List<Long> boundaries = RecordBoundaryProbe.advancingBoundaries(
            csvReader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES),
            object,
            payload.length,
            2L * 1024 * 1024,
            csvReader.minimumSegmentSize(),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            RecordBoundaryProbe.READ_CANCELLED_MESSAGE
        );
        int probes = boundaries.size() - 1;
        assertEquals(12, probes);
        long maxExpectedBytes = (long) probes * RecordBoundaryProbe.MAX_DRAIN_BYTES;
        assertThat(
            "expected <= MAX_DRAIN_BYTES requested per probe for short CSV rows, got "
                + requestedBytes.get()
                + " bytes across "
                + probes
                + " probes",
            requestedBytes.get(),
            Matchers.lessThanOrEqualTo(maxExpectedBytes)
        );
    }

    /**
     * Proves short-record probes started at {@link RecordBoundaryProbe#MAX_DRAIN_BYTES} drain cleanly for
     * connection reuse instead of aborting the underlying stream.
     */
    public void testAdvancingBoundariesShortRecordDrainsWithoutAbort() throws IOException {
        StringBuilder csv = new StringBuilder("id,val,tag\n");
        long row = 0L;
        while (csv.length() < 5 * 1024 * 1024) {
            csv.append(row).append(',').append(row * 3L).append(',').append(row % 97L).append('\n');
            row++;
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(payload, tracking);
        BlockFactory bf = blockFactory();
        SegmentableFormatReader csvReader = (SegmentableFormatReader) new CsvFormatReader(bf).withConfig(Map.of("mode", "plain"));
        List<Long> boundaries = RecordBoundaryProbe.advancingBoundaries(
            csvReader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES),
            object,
            payload.length,
            1024L * 1024L,
            csvReader.minimumSegmentSize(),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            RecordBoundaryProbe.READ_CANCELLED_MESSAGE
        );
        int probes = boundaries.size() - 1;
        assertThat("expected multiple boundary probes", probes, Matchers.greaterThanOrEqualTo(2));
        assertEquals("short-row probes at MAX_DRAIN_BYTES must drain rather than abort", 0, tracking.abortCalls.get());
        assertThat(tracking.bytesConsumed.get(), Matchers.lessThanOrEqualTo((long) probes * RecordBoundaryProbe.MAX_DRAIN_BYTES));
    }

    /**
     * Proves geometric window growth in {@link RecordBoundaryProbe#advancingBoundaries} still finds
     * boundaries past records wider than the initial {@link RecordBoundaryProbe#MAX_DRAIN_BYTES} (128 KiB) probe window.
     */
    public void testAdvancingBoundariesGrowsWindowForWideRecord() throws IOException {
        StringBuilder csv = new StringBuilder("id,pad\n");
        String widePad = "x".repeat(200 * 1024);
        long row = 0L;
        while (csv.length() < 5 * 1024 * 1024) {
            csv.append(row++).append(',').append(widePad).append('\n');
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(payload, tracking);
        BlockFactory bf = blockFactory();
        SegmentableFormatReader csvReader = (SegmentableFormatReader) new CsvFormatReader(bf).withConfig(Map.of("mode", "plain"));
        List<Long> boundaries = RecordBoundaryProbe.advancingBoundaries(
            csvReader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES),
            object,
            payload.length,
            1024L * 1024L,
            csvReader.minimumSegmentSize(),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            RecordBoundaryProbe.READ_CANCELLED_MESSAGE
        );
        assertThat(boundaries.size(), Matchers.greaterThanOrEqualTo(3));
        for (int i = 1; i < boundaries.size(); i++) {
            assertEquals("boundary must immediately follow newline", '\n', payload[boundaries.get(i).intValue() - 1]);
        }
    }

    /**
     * Proves a CRLF split across the initial {@link RecordBoundaryProbe#MAX_DRAIN_BYTES} (128 KiB) window edge
     * retries with a doubled window and cuts after LF rather than splitting between CR and LF.
     */
    public void testAdvancingBoundariesCrlfSplitAtInitialWindowEdge() throws IOException {
        long stride = 1024L * 1024L;
        int fileLength = 2 * 1024 * 1024 + 512 * 1024;
        byte[] payload = new byte[fileLength];
        Arrays.fill(payload, (byte) 'a');
        int crIndex = (int) (stride + RecordBoundaryProbe.INITIAL_ADVANCING_PROBE_WINDOW - 1);
        payload[crIndex] = '\r';
        payload[crIndex + 1] = '\n';
        List<Long> getLengths = new ArrayList<>();
        StorageObject object = new InMemoryStorageObject(payload) {
            @Override
            public InputStream newStream(long position, long length) {
                getLengths.add(length);
                return super.newStream(position, length);
            }
        };
        BlockFactory bf = blockFactory();
        SegmentableFormatReader csvReader = (SegmentableFormatReader) new CsvFormatReader(bf).withConfig(Map.of("mode", "plain"));
        List<Long> boundaries = RecordBoundaryProbe.advancingBoundaries(
            csvReader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES),
            object,
            payload.length,
            stride,
            csvReader.minimumSegmentSize(),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            RecordBoundaryProbe.READ_CANCELLED_MESSAGE
        );
        assertEquals(List.of(0L, crIndex + 2L), boundaries);
        assertEquals(
            List.of(RecordBoundaryProbe.INITIAL_ADVANCING_PROBE_WINDOW, RecordBoundaryProbe.INITIAL_ADVANCING_PROBE_WINDOW * 2L),
            getLengths
        );
    }

    /**
     * Proves geometric window growth issues [128 KiB, 256 KiB, 512 KiB] GETs for a 300 KiB record.
     */
    public void testAdvancingBoundariesLongRecordGetCount() throws IOException {
        long stride = 1024L * 1024L;
        int fileLength = 2 * 1024 * 1024 + 512 * 1024;
        byte[] payload = new byte[fileLength];
        Arrays.fill(payload, (byte) 'x');
        int lfIndex = (int) stride + 300 * 1024;
        payload[lfIndex] = '\n';
        List<Long> getLengths = new ArrayList<>();
        StorageObject object = new InMemoryStorageObject(payload) {
            @Override
            public InputStream newStream(long position, long length) {
                getLengths.add(length);
                return super.newStream(position, length);
            }
        };
        BlockFactory bf = blockFactory();
        SegmentableFormatReader csvReader = (SegmentableFormatReader) new CsvFormatReader(bf).withConfig(Map.of("mode", "plain"));
        List<Long> boundaries = RecordBoundaryProbe.advancingBoundaries(
            csvReader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES),
            object,
            payload.length,
            stride,
            csvReader.minimumSegmentSize(),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            RecordBoundaryProbe.READ_CANCELLED_MESSAGE
        );
        assertEquals(List.of(0L, lfIndex + 1L), boundaries);
        long init = RecordBoundaryProbe.INITIAL_ADVANCING_PROBE_WINDOW;
        assertEquals(List.of(init, init * 2L, init * 4L), getLengths);
    }

    /**
     * A non-strided but proven-capable splitter (default/quoted CSV, whose quoted fields may embed newlines) is
     * segmented via the proven-probe path: {@link ParallelParsingCoordinator#computeSegments} emits segments
     * whose boundaries are all true record starts. Correctness is checked against the trusted sequential scanner
     * {@link RecordSplitter#findNextRecordBoundary} looped from the file start (its prefix sums are the true
     * record starts), so a boundary cut inside a quoted field or after a lone {@code \r} would fail. The segments
     * must also cover the whole file with no gaps.
     */
    public void testComputeSegmentsProvesQuotedSplitterBoundaries() throws IOException {
        StringBuilder csv = new StringBuilder("id,name\n");
        int row = 0;
        while (csv.length() < 3 * 1024 * 1024) {
            if (row % 2 == 0) {
                csv.append(row).append(",\"embedded\nnewline \"\"q\"\"\"\n");
            } else {
                csv.append(row).append(",\"value\"\r\n"); // CRLF row so the oracle also guards \r handling
            }
            row++;
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(payload);
        // Default construction => quoting on => CsvRecordSplitter: non-strided but proven-capable.
        CsvFormatReader csvReader = new CsvFormatReader(blockFactory());
        Set<Long> trueStarts = trueRecordStarts(csvReader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES), payload);

        List<long[]> segments = ParallelParsingCoordinator.computeSegments(
            csvReader,
            obj,
            payload.length,
            4,
            csvReader.minimumSegmentSize()
        );

        assertThat("expected multiple proven segments", segments.size(), Matchers.greaterThan(1));
        long covered = 0;
        long cursor = 0;
        for (long[] seg : segments) {
            assertEquals("segments must be contiguous with no gaps", cursor, seg[0]);
            covered += seg[1];
            cursor = seg[0] + seg[1];
            if (seg[0] == 0L) {
                continue;
            }
            assertTrue("segment boundary " + seg[0] + " must be a true record start", trueStarts.contains(seg[0]));
        }
        assertEquals("segments must cover the entire file", payload.length, covered);
    }

    /**
     * True record starts: the file start (0) plus every prefix sum of {@link RecordSplitter#findNextRecordBoundary}
     * consumed lengths from the trusted sequential scanner.
     */
    private static Set<Long> trueRecordStarts(RecordSplitter splitter, byte[] payload) throws IOException {
        Set<Long> starts = new TreeSet<>();
        starts.add(0L);
        long acc = 0;
        BufferedInputStream in = new BufferedInputStream(new ByteArrayInputStream(payload));
        long consumed;
        while ((consumed = splitter.findNextRecordBoundary(in)) >= 0) {
            acc += consumed;
            starts.add(acc);
        }
        return starts;
    }

    /**
     * Completeness across a multi-segment file: every row is emitted exactly once. This replaces a former
     * "preserves order" assertion. Pages are now emitted in completion (as-ready) order, not segment order,
     * so cross-segment row order is intentionally not preserved (an external scan has no order guarantee
     * absent an explicit SORT). The contract this test guards is exactly-once delivery of all rows, so it
     * sorts before comparing.
     */
    public void testParallelReadEmitsAllRowsExactlyOnce() throws Exception {
        StringBuilder sb = new StringBuilder();
        int lineCount = 200;
        for (int i = 0; i < lineCount; i++) {
            sb.append("line-").append(String.format(java.util.Locale.ROOT, "%04d", i)).append("\n");
        }
        String content = sb.toString();
        byte[] contentBytes = content.getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(contentBytes);
        BlockFactory blockFactory = blockFactory();
        LineFormatReader reader = new LineFormatReader(blockFactory);

        // Verify segments cover the full file
        List<long[]> segments = ParallelParsingCoordinator.computeSegments(reader, obj, contentBytes.length, 4, 1);
        long totalCoverage = 0;
        for (long[] seg : segments) {
            totalCoverage += seg[1];
        }
        assertEquals("Segments must cover entire file", contentBytes.length, totalCoverage);
        assertThat("test needs a genuinely multi-segment file to be meaningful", segments.size(), Matchers.greaterThan(1));

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 50, 4, exec);

            List<String> allLines = new ArrayList<>();
            try (iter) {
                while (iter.hasNext()) {
                    Page page = iter.next();
                    BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
                    BytesRef scratch = new BytesRef();
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        allLines.add(block.getBytesRef(i, scratch).utf8ToString());
                    }
                    page.releaseBlocks();
                }
            }

            assertEquals("All lines should be read", lineCount, allLines.size());
            // Order-insensitive: emission order is as-ready, so sort before comparing the set.
            List<String> sorted = new ArrayList<>(allLines);
            Collections.sort(sorted);
            for (int i = 0; i < lineCount; i++) {
                assertEquals(
                    "every line must appear exactly once",
                    "line-" + String.format(java.util.Locale.ROOT, "%04d", i),
                    sorted.get(i)
                );
            }
        } finally {
            exec.shutdown();
        }
    }

    public void testParallelReadSingleThread() throws Exception {
        String content = "alpha\nbeta\ngamma\n";
        StorageObject obj = new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
        BlockFactory blockFactory = blockFactory();
        LineFormatReader reader = new LineFormatReader(blockFactory);

        ExecutorService exec = Executors.newSingleThreadExecutor();
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 100, 1, exec);

            List<String> allLines = new ArrayList<>();
            try (iter) {
                while (iter.hasNext()) {
                    Page page = iter.next();
                    BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
                    BytesRef scratch = new BytesRef();
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        allLines.add(block.getBytesRef(i, scratch).utf8ToString());
                    }
                    page.releaseBlocks();
                }
            }

            assertEquals(3, allLines.size());
            assertEquals("alpha", allLines.get(0));
            assertEquals("beta", allLines.get(1));
            assertEquals("gamma", allLines.get(2));
        } finally {
            exec.shutdown();
        }
    }

    /**
     * Early-close leak regression for {@code AsReadyParallelIterator}'s own look-ahead. Distinct from the
     * per-reader {@link BufferingPageIterator} buffer: the coordinator parks one as-ready page in its
     * private {@code buffered} field when {@code hasNext()} runs ahead of {@code next()}. A consumer that
     * aborts after {@code hasNext()} (a pushed-down {@code LIMIT}, a cancellation, a downstream error)
     * reaches {@code close()} with that page still parked; {@code close()} must release it (and drain the
     * shared queue, and wait out the workers so each releases its own in-flight page) or the breaker leaks.
     * A genuinely multi-segment file is required so the parallel path engages rather than the single-stream
     * fallback (which returns the reader's own iterator directly).
     */
    public void testCloseReleasesBufferedPageOnEarlyTermination() throws Exception {
        StringBuilder sb = new StringBuilder();
        int lineCount = 500;
        for (int i = 0; i < lineCount; i++) {
            sb.append("line-").append(String.format(java.util.Locale.ROOT, "%04d", i)).append('\n');
        }
        byte[] contentBytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(contentBytes);

        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(64)).withCircuitBreaking();
        CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        BlockFactory trackingFactory = BlockFactory.builder(bigArrays).breaker(breaker).build();
        LineFormatReader reader = new LineFormatReader(trackingFactory);

        // Guard: the test only exercises AsReadyParallelIterator if the file actually splits.
        assertThat(
            "test needs a genuinely multi-segment file or it would hit the single-stream fallback",
            ParallelParsingCoordinator.computeSegments(reader, obj, contentBytes.length, 4, 1).size(),
            Matchers.greaterThan(1)
        );

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            // Small batch + many lines => several pages produced; a hasNext() parks one in `buffered`.
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 8, 4, exec);
            assertTrue("workers should produce at least one page", iter.hasNext());
            assertThat("hasNext must have parked a buffered page", breaker.getUsed(), Matchers.greaterThan(0L));

            // Abandon without draining: this is the LIMIT / cancel / downstream-error shape.
            iter.close();

            assertEquals(
                "close() must release the parked buffered page, drain the queue, and let workers release their in-flight pages",
                0L,
                breaker.getUsed()
            );
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    /**
     * A pre-signed URL carries its signature in its query string, so the location this warning names must not be
     * the full one. An early close -- the LIMIT or cancel shape -- is what closes the storage object here.
     */
    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.ParallelParsingCoordinator:WARN",
        reason = "the close give-up is a warning, and this asserts its location carries no signature"
    )
    public void testAFailedCloseDoesNotLogAPreSignedUrlsSignature() throws Exception {
        byte[] contentBytes = repeatedLines(500);
        String signature = "X-Amz-Signature=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
        String path = "https://bucket.s3.example.com/data/employees.csv?" + signature;
        StorageObject obj = new FailingCloseStorageObject(contentBytes, path);
        LineFormatReader reader = new LineFormatReader(blockFactory());

        // Guard: a single-segment file takes the fallback that hands back the reader's own iterator, and the
        // coordinator close that this warning sits in never runs.
        assertThat(
            "test needs a genuinely multi-segment file or the close under test never runs",
            ParallelParsingCoordinator.computeSegments(reader, obj, contentBytes.length, 4, 1).size(),
            Matchers.greaterThan(1)
        );

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try (MockLog mockLog = MockLog.capture(ParallelParsingCoordinator.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the close warning, naming the location without its query string",
                    ParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*Failed to close storage object for [https://bucket.s3.example.com/data/employees.csv]*"
                )
            );
            // Paired with the expectation above, so this cannot pass by the warning never being logged at all.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no signature on any warning",
                    ParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*" + signature + "*"
                )
            );
            // Abandon without draining: the LIMIT / cancel shape, which is what closes the storage object. The
            // close runs on the way out of the block, so a failed assertion inside it still releases the pages.
            try (CloseableIterator<Page> it = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 8, 4, exec)) {
                assertTrue("workers should produce at least one page", it.hasNext());
            }
            mockLog.assertAllExpectationsMatched();
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    /**
     * The sibling of the close warning above, on the other give-up an early close reaches. Ordinary worker
     * completion closes the same streams, so only the leader's fails here: the leader is parked mid-segment
     * when the abort runs, which is the one close no finished worker performs.
     */
    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.ParallelParsingCoordinator:WARN",
        reason = "the abort give-up is a warning, and this asserts its location carries no signature"
    )
    public void testAFailedStreamAbortDoesNotLogAPreSignedUrlsSignature() throws Exception {
        byte[] contentBytes = repeatedLines(800);
        String signature = "X-Amz-Signature=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
        String path = "https://bucket.s3.example.com/data/employees.csv?" + signature;
        CountDownLatch leaderRelease = new CountDownLatch(1);
        CountDownLatch leaderParked = new CountDownLatch(1);
        FailingAbortStorageObject obj = new FailingAbortStorageObject(contentBytes, path, leaderRelease);
        FirstSegmentStallingReader reader = new FirstSegmentStallingReader(blockFactory(), leaderRelease, leaderParked);

        // Guard: a single-segment file takes the fallback that hands back the reader's own iterator, and the
        // abort this warning sits in never runs.
        assertThat(
            "test needs a genuinely multi-segment file or the abort under test never runs",
            ParallelParsingCoordinator.computeSegments(new LineFormatReader(blockFactory()), obj, contentBytes.length, 4, 1).size(),
            Matchers.greaterThan(1)
        );

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try (MockLog mockLog = MockLog.capture(ParallelParsingCoordinator.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the abort warning, naming the location without its query string",
                    ParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*Failed to abort stream for [https://bucket.s3.example.com/data/employees.csv]*"
                )
            );
            // Paired with the expectation above, so this cannot pass by the warning never being logged at all.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no signature on any warning",
                    ParallelParsingCoordinator.class.getCanonicalName(),
                    Level.WARN,
                    "*" + signature + "*"
                )
            );
            // Abandon with the leader still parked: its stream is live, so the close aborts it rather than
            // waiting for it. The wide dispatch window keeps a later segment open alongside the parked
            // leader, so the page this pulls can only have come from one of those.
            try (
                CloseableIterator<Page> it = ParallelParsingCoordinator.parallelRead(
                    reader,
                    obj,
                    List.of("line"),
                    50,
                    4,
                    exec,
                    null,
                    false,
                    true,
                    null,
                    4
                )
            ) {
                assertTrue("a later segment should produce a page while the leader is parked", it.hasNext());
                // A page from a later segment says nothing about where the leader got to. Opening its stream is
                // not enough either: a leader still reading its first batch when the close sets the closed flag
                // stops on its own and closes its stream itself, and if that close removes the stream before the
                // abort does, the warning is never logged. A leader parked past that check holds its stream until
                // the abort closes it or its stall times out, so waiting for the park is what makes the warning
                // this asserts reachable.
                assertTrue("the leading segment never parked", leaderParked.await(30, TimeUnit.SECONDS));
            }
            mockLog.assertAllExpectationsMatched();
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    /**
     * Contract: when a consumer wraps {@link ParallelParsingCoordinator#parallelRead}'s outer
     * iterator with a {@link StatsCapturingIterator}-bound sink, every per-segment chunk's
     * {@link ExternalStatsCapture#record} contribution must reach that sink — regardless of which
     * worker thread the chunk's iterator was drained on. The production {@code CsvFormatReader} /
     * {@code NdJsonPageIterator} close hooks call {@code ExternalStatsCapture.record(...)} once
     * per drained chunk; the coordinator-side reconciler relies on those partials plus the outer
     * finalize marker to reconstruct a whole-file stat. Lose the partials, lose the warm-path
     * aggregate pushdown for any file large enough to be parallel-parsed.
     * <p>
     * {@code ExternalStatsCapture}'s active sink is a plain {@link ThreadLocal} that does not
     * propagate to executor threads, so the coordinator threads through an explicit
     * {@code captureSink} parameter and binds it around the per-segment {@code reader.read(...)
     * .close()} block inside {@code parseSegment}. This test asserts that bind actually wires
     * each worker's published contribution into the consumer-owned sink.
     */
    public void testParallelReadPropagatesPerSegmentPartialsToSink() throws Exception {
        // Build a multi-segment file. Lines are short so 4 workers each see at least one chunk
        // when parallelism=4 + minimumSegmentSize=1.
        StringBuilder sb = new StringBuilder();
        int lineCount = 200;
        for (int i = 0; i < lineCount; i++) {
            sb.append("line-").append(String.format(java.util.Locale.ROOT, "%04d", i)).append("\n");
        }
        byte[] contentBytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(contentBytes);
        String path = obj.path().toString();
        StatsPublishingLineReader reader = new StatsPublishingLineReader(blockFactory(), path);

        // Sanity: this fixture must actually exercise the multi-segment path, otherwise the bug
        // is masked by the single-segment fast path that runs inline on the caller thread.
        List<long[]> segments = ParallelParsingCoordinator.computeSegments(
            reader,
            obj,
            contentBytes.length,
            4,
            reader.minimumSegmentSize()
        );
        assertThat("test must drive the multi-segment worker path", segments.size(), Matchers.greaterThanOrEqualTo(2));

        ConcurrentMap<String, List<Map<String, Object>>> sink = ExternalStatsCapture.newSink();
        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            // Use the explicit-sink overload: the coordinator binds `sink` on each worker around
            // the per-segment reader.read(...).close() so the close hook's record() call lands in
            // the same map the consumer's StatsCapturingIterator binds for the outer finalize marker.
            CloseableIterator<Page> outer = ParallelParsingCoordinator.parallelRead(
                reader,
                obj,
                List.of("line"),
                50,
                4,
                exec,
                null,
                false,
                true,
                null,
                ParallelParsingCoordinator.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS,
                sink
            );
            try (CloseableIterator<Page> iter = StatsCapturingIterator.wrap(outer, sink)) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        } finally {
            exec.shutdown();
        }

        List<Map<String, Object>> contributions = sink.getOrDefault(path, List.of());
        long partialCount = contributions.stream().filter(m -> Boolean.TRUE.equals(m.get(ExternalStats.PARTIAL_CHUNK_KEY))).count();

        // One partial per segment is the contract. Cap the lower bound at "at least 2" so the
        // assertion stays stable against future tweaks to the boundary-probing heuristic.
        assertThat(
            "Parallel parsing must propagate per-segment partials to the bound sink. Saw "
                + contributions.size()
                + " total contributions, "
                + partialCount
                + " partials, across "
                + segments.size()
                + " segments. Contributions: "
                + contributions,
            partialCount,
            Matchers.greaterThanOrEqualTo(2L)
        );
    }

    /**
     * The guard on the {@code stripeStaging.flush()} that {@code close()} runs. A read whose byte range both
     * begins and ends inside one stripe's grid cell — a mid-file macro-split, which is the shape a file-global
     * stripe grid exists to tile — covers neither of that stripe's grid lines, so the staging area can never
     * decide the stripe is whole and nothing it holds reaches the capture sink on its own. Only the flush
     * publishes it, and without the flush the bytes this read genuinely covered never reach the coordinator's
     * interval cover: the stripe stays uncommitted however many sibling reads tile the rest of it.
     * <p>
     * The control is the assertion inside the drain. Every chunk has handed its piece over by then and the sink
     * is still empty, so the record below can only have come from the close path.
     */
    public void testClosingTheReadStagesTheStripeNoChunkCouldAnchor() throws Exception {
        StringBuilder sb = new StringBuilder();
        int lineCount = 200;
        for (int i = 0; i < lineCount; i++) {
            sb.append("line-").append(i).append("\n");
        }
        byte[] contentBytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(contentBytes);
        String path = obj.path().toString();
        StripePieceLineReader reader = new StripePieceLineReader(blockFactory(), path);

        // Sanity: the single-segment fallback reads the whole storage object with no stripe sink at all, so a
        // fixture that degenerated to it would say nothing about the staging area or the flush.
        assertThat(
            "test must drive the multi-segment worker path",
            ParallelParsingCoordinator.computeSegments(reader, obj, contentBytes.length, 4, reader.minimumSegmentSize()).size(),
            Matchers.greaterThanOrEqualTo(2)
        );

        // A grid cell wider than the whole read, entered one byte past its left grid line: no chunk covers
        // either grid line, so no piece the staging area holds ever completes its cell.
        long stripeSize = 1L << 30;
        long baseFileOffset = 1L;

        ConcurrentMap<String, List<Map<String, Object>>> sink = ExternalStatsCapture.newSink();
        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> outer = ParallelParsingCoordinator.parallelRead(
                reader,
                obj,
                List.of("line"),
                50,
                4,
                exec,
                null,
                true,  // a macro-split's bytes begin on a record boundary
                false, // and carry no file leader
                null,
                baseFileOffset,
                ParallelParsingCoordinator.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS,
                sink,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                stripeSize,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                false // not the file's final split, so the trailing chunk anchors no right grid line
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
            exec.shutdown();
        }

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
        assertNotEquals(
            "and it is not the file's final split, so it anchors no right grid line",
            Boolean.TRUE,
            record.get(ExternalStats.STRIPE_AT_END_KEY)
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

    public void testParallelReadEmptyFile() throws Exception {
        StorageObject obj = new InMemoryStorageObject(new byte[0]);
        BlockFactory blockFactory = blockFactory();
        LineFormatReader reader = new LineFormatReader(blockFactory);

        ExecutorService exec = Executors.newFixedThreadPool(2);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 100, 4, exec);

            try (iter) {
                assertFalse("Empty file should produce no pages", iter.hasNext());
            }
        } finally {
            exec.shutdown();
        }
    }

    public void testFindNextRecordBoundaryNewline() throws IOException {
        NewlineSegmentableReader reader = new NewlineSegmentableReader(1);

        byte[] data = "abcde\nfghij\n".getBytes(StandardCharsets.UTF_8);
        try (InputStream stream = new ByteArrayInputStream(data)) {
            long skipped = reader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES).findNextRecordBoundary(stream);
            assertEquals(6, skipped);
        }
    }

    public void testFindNextRecordBoundaryCRLF() throws IOException {
        NewlineSegmentableReader reader = new NewlineSegmentableReader(1);

        byte[] data = "abcde\r\nfghij\n".getBytes(StandardCharsets.UTF_8);
        try (InputStream stream = new ByteArrayInputStream(data)) {
            long skipped = reader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES).findNextRecordBoundary(stream);
            assertEquals(7, skipped);
        }
    }

    public void testFindNextRecordBoundaryEOF() throws IOException {
        NewlineSegmentableReader reader = new NewlineSegmentableReader(1);

        byte[] data = "no-newline-here".getBytes(StandardCharsets.UTF_8);
        try (InputStream stream = new ByteArrayInputStream(data)) {
            long skipped = reader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES).findNextRecordBoundary(stream);
            assertEquals(-1, skipped);
        }
    }

    public void testParallelReadHandlesRejectedExecution() throws Exception {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 100; i++) {
            sb.append("line-").append(i).append("\n");
        }
        String content = sb.toString();
        StorageObject obj = new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
        BlockFactory blockFactory = blockFactory();
        LineFormatReader reader = new LineFormatReader(blockFactory);

        ExecutorService exec = Executors.newFixedThreadPool(2);
        exec.shutdown();

        RuntimeException ex = expectThrows(RuntimeException.class, () -> {
            try (CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 50, 4, exec)) {
                while (iter.hasNext()) {
                    Page page = iter.next();
                    page.releaseBlocks();
                }
            }
        });
        assertNotNull("Should propagate rejection error", ex);
    }

    private static final int REPRO_PARALLELISM = 12;
    private static final int REPRO_POOL_SIZE = 8; // wider than the small cap, so an uncapped run can open many at once
    private static final int REPRO_SMALL_CAP = 3;

    /**
     * Hard regression gate for the fix: with {@code external_max_concurrent_open_segments = cap}, the number of
     * concurrently-open object-store range streams never exceeds {@code cap}, no matter how many segments
     * or parser threads exist. This is an upper bound the window enforces regardless of thread scheduling,
     * so it is not timing-dependent. {@link StreamCountingStorageObject} holds each open briefly so that a
     * regressed (uncapped) implementation would open more than {@code cap} at once and trip this assertion.
     */
    public void testCapBoundsConcurrentOpenSegments() throws Exception {
        byte[] content = repeatedLines(1200);
        int cappedPeak = peakConcurrentOpensFor(content, REPRO_PARALLELISM, REPRO_SMALL_CAP, REPRO_POOL_SIZE);
        assertThat(
            "peak concurrently-open range streams [" + cappedPeak + "] must not exceed the cap [" + REPRO_SMALL_CAP + "]",
            cappedPeak,
            Matchers.lessThanOrEqualTo(REPRO_SMALL_CAP)
        );
    }

    /**
     * Best-effort reproduction of the unbounded-fanout congestion (in plain terms:
     * a wide read opened every segment's stream at once and pinned the heap). Run uncapped, the peak should
     * climb well above the small cap. Demonstrating that requires threads to actually overlap, which a
     * heavily loaded or serializing scheduler cannot guarantee, so this is an {@code assumeTrue} diagnostic,
     * not a hard gate — the hard invariant lives in {@link #testCapBoundsConcurrentOpenSegments}.
     */
    public void testUncappedReproducesCongestion() throws Exception {
        byte[] content = repeatedLines(1200);
        int segmentCount = ParallelParsingCoordinator.computeSegments(
            new LineFormatReader(blockFactory()),
            new StreamCountingStorageObject(content),
            content.length,
            REPRO_PARALLELISM,
            1
        ).size();
        assertThat("test needs more segments than the small cap to be meaningful", segmentCount, Matchers.greaterThan(REPRO_SMALL_CAP));

        // cap >= segment count == no effective cap (the pre-fix shape).
        int congestedPeak = peakConcurrentOpensFor(content, REPRO_PARALLELISM, segmentCount, REPRO_POOL_SIZE);
        assumeTrue(
            "uncapped run only congests when threads overlap; skipped on a serializing/loaded scheduler (peak="
                + congestedPeak
                + ", cap="
                + REPRO_SMALL_CAP
                + ")",
            congestedPeak > REPRO_SMALL_CAP
        );
    }

    public void testStopSupplierSkipsAllSegmentReads() throws Exception {
        byte[] content = repeatedLines(1200);
        InMemoryStorageObject probe = new InMemoryStorageObject(content);
        int segmentCount = ParallelParsingCoordinator.computeSegments(
            new LineFormatReader(blockFactory()),
            probe,
            content.length,
            REPRO_PARALLELISM,
            1
        ).size();
        assertThat("need enough segments that skip-open is observable", segmentCount, Matchers.greaterThan(4));

        CountingLineReader reader = new CountingLineReader(blockFactory());
        StreamCountingStorageObject obj = new StreamCountingStorageObject(content);
        ExecutorService exec = Executors.newFixedThreadPool(REPRO_POOL_SIZE);
        try (
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                reader,
                obj,
                List.of("line"),
                50,
                REPRO_PARALLELISM,
                exec,
                2,
                () -> true
            )
        ) {
            assertFalse(iter.hasNext());
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
        assertEquals(0, reader.reads.get());
    }

    public void testStopSupplierAfterFirstPageSkipsLaterSegments() throws Exception {
        byte[] content = repeatedLines(1200);
        InMemoryStorageObject probe = new InMemoryStorageObject(content);
        int segmentCount = ParallelParsingCoordinator.computeSegments(
            new LineFormatReader(blockFactory()),
            probe,
            content.length,
            REPRO_PARALLELISM,
            1
        ).size();
        assertThat("need enough segments that skip-open is observable", segmentCount, Matchers.greaterThan(4));

        CountingLineReader reader = new CountingLineReader(blockFactory());
        StreamCountingStorageObject obj = new StreamCountingStorageObject(content);
        AtomicBoolean stop = new AtomicBoolean(false);
        ExecutorService exec = Executors.newFixedThreadPool(REPRO_POOL_SIZE);
        try (
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                reader,
                obj,
                List.of("line"),
                50,
                REPRO_PARALLELISM,
                exec,
                2,
                stop::get
            )
        ) {
            assertTrue(iter.hasNext());
            iter.next().releaseBlocks();
            stop.set(true);
            while (iter.hasNext()) {
                iter.next().releaseBlocks();
            }
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
        assertThat(reader.reads.get(), Matchers.greaterThan(0));
        assertThat(reader.reads.get(), Matchers.lessThanOrEqualTo(4));
        assertThat(reader.reads.get(), Matchers.lessThan(segmentCount));
    }

    /** Runs the parallel read once with the given {@code maxConcurrentOpenSegments} and returns the peak concurrent opens. */
    private int peakConcurrentOpensFor(byte[] content, int parallelism, int maxConcurrentOpenSegments, int poolSize) throws Exception {
        StreamCountingStorageObject obj = new StreamCountingStorageObject(content);
        LineFormatReader reader = new LineFormatReader(blockFactory());
        ExecutorService exec = Executors.newFixedThreadPool(poolSize);
        try {
            try (
                CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                    reader,
                    obj,
                    List.of("line"),
                    50,
                    parallelism,
                    exec,
                    null,
                    false,
                    true,
                    null,
                    maxConcurrentOpenSegments,
                    null
                )
            ) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
        assertThat("sanity: more range streams opened than the cap", obj.totalOpens(), Matchers.greaterThan(maxConcurrentOpenSegments));
        return obj.peakConcurrent();
    }

    private static byte[] repeatedLines(int n) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < n; i++) {
            sb.append("line-").append(String.format(java.util.Locale.ROOT, "%05d", i)).append("\n");
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Tightest window: {@code external_max_concurrent_open_segments == 1}. Asserts only one segment stream is ever
     * open at a time and the read completes (no deadlock). At cap=1 segments run strictly one after another
     * — the next is submitted only in the previous worker's finally — so the single FIFO shared queue
     * happens to yield rows in file order. That ordering is a <em>consequence</em> of serial execution here,
     * not a general contract: with cap &gt; 1 pages emit in as-ready order (see
     * {@link #testParallelReadEmitsAllRowsExactlyOnce} and {@link #testEmitsReadySegmentBeforeSlowerEarlierSegment}).
     */
    public void testCapOfOneIsSerialPreservesOrderAndProgresses() throws Exception {
        final int parallelism = 8; // many threads available, but the cap must keep opens to 1
        int rows = 600;
        byte[] content = repeatedLines(rows);
        StreamCountingStorageObject obj = new StreamCountingStorageObject(content);
        LineFormatReader reader = new LineFormatReader(blockFactory());

        List<String> read = new ArrayList<>();
        ExecutorService exec = Executors.newFixedThreadPool(parallelism);
        try {
            try (
                CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                    reader,
                    obj,
                    List.of("line"),
                    50,
                    parallelism,
                    exec,
                    null,
                    false,
                    true,
                    null,
                    1,
                    null
                )
            ) {
                while (iter.hasNext()) {
                    Page p = iter.next();
                    BytesRefBlock block = (BytesRefBlock) p.getBlock(0);
                    BytesRef scratch = new BytesRef();
                    for (int i = 0; i < block.getPositionCount(); i++) {
                        read.add(block.getBytesRef(block.getFirstValueIndex(i), scratch).utf8ToString());
                    }
                    p.releaseBlocks();
                }
            }
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate (possible deadlock at cap=1)", exec.awaitTermination(60, TimeUnit.SECONDS));
        }

        assertThat("cap=1 must keep at most one segment stream open", obj.peakConcurrent(), Matchers.lessThanOrEqualTo(1));
        assertThat("all rows must be read", read.size(), Matchers.equalTo(rows));
        for (int i = 0; i < rows; i++) {
            assertThat("rows must stay in file order", read.get(i), Matchers.equalTo(String.format(java.util.Locale.ROOT, "line-%05d", i)));
        }
        assertThat("no segment stream may be left open after close", obj.currentOpen(), Matchers.equalTo(0));
    }

    /**
     * Mid-stream teardown: the consumer abandons after a few pages and closes the iterator. Exercises the
     * close path + the early-return guard + the window cascade for not-yet-run segments. Asserts close
     * returns (no hang) and no segment read stream is left open — i.e. the cascade still poisons/finishes
     * every segment so nothing leaks an object-store stream.
     */
    public void testCloseMidStreamLeaksNoOpenStreams() throws Exception {
        final int parallelism = 6;
        byte[] content = repeatedLines(2000);
        StreamCountingStorageObject obj = new StreamCountingStorageObject(content);
        LineFormatReader reader = new LineFormatReader(blockFactory());

        ExecutorService exec = Executors.newFixedThreadPool(parallelism);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                reader,
                obj,
                List.of("line"),
                50,
                parallelism,
                exec,
                null,
                false,
                true,
                null,
                3,
                null
            );
            // Consume just a couple of pages, then abandon the rest and close early.
            int pages = 0;
            while (iter.hasNext() && pages < 2) {
                iter.next().releaseBlocks();
                pages++;
            }
            iter.close();
            assertThat("expected to consume at least one page before closing", pages, Matchers.greaterThan(0));
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate after early close", exec.awaitTermination(60, TimeUnit.SECONDS));
        }

        assertThat("early close must leave no segment stream open", obj.currentOpen(), Matchers.equalTo(0));
    }

    public void testFirstErrorAbortsHangingSiblingSegmentStreams() throws Exception {
        byte[] content = repeatedLines(400);
        LineFormatReader reader = new LineFormatReader(blockFactory());
        assertThat(
            "test needs a genuinely multi-segment file or it hits the single-stream fallback",
            ParallelParsingCoordinator.computeSegments(reader, new InMemoryStorageObject(content), content.length, 4, 1).size(),
            Matchers.greaterThan(1)
        );
        HangingSegmentStorageObject obj = new HangingSegmentStorageObject(content, true);
        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            try (
                CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                    reader,
                    obj,
                    List.of("line"),
                    50,
                    4,
                    exec,
                    null,
                    false,
                    true,
                    null,
                    4,
                    null
                )
            ) {
                assertTrue("sibling segment must park in read", obj.awaitParked(5, TimeUnit.SECONDS));
                assertEquals("probes must not have aborted parked workers", 0, obj.abortCalls());
                long abortStartNanos = System.nanoTime();
                obj.failLeader();
                RuntimeException thrown = expectThrows(RuntimeException.class, () -> {
                    while (iter.hasNext()) {
                        iter.next().releaseBlocks();
                    }
                });
                iter.close();
                long elapsedMs = (System.nanoTime() - abortStartNanos) / 1_000_000L;
                IOException io = (IOException) ExceptionsHelper.unwrap(thrown, IOException.class);
                assertNotNull(io);
                assertThat(io.getMessage(), Matchers.containsString("segment 0 failed"));
                assertThat("sibling abort must be prompt", elapsedMs, Matchers.lessThan(5_000L));
                assertThat(obj.abortCalls(), Matchers.greaterThanOrEqualTo(1));
                assertEquals("no segment stream may remain open", 0, obj.currentOpen());
            }
        } finally {
            exec.shutdown();
            assertTrue(exec.awaitTermination(15, TimeUnit.SECONDS));
        }
    }

    public void testCloseAbortsHangingSegmentStreams() throws Exception {
        byte[] content = repeatedLines(400);
        LineFormatReader reader = new LineFormatReader(blockFactory());
        assertThat(
            "test needs a genuinely multi-segment file or it hits the single-stream fallback",
            ParallelParsingCoordinator.computeSegments(reader, new InMemoryStorageObject(content), content.length, 4, 1).size(),
            Matchers.greaterThan(1)
        );
        HangingSegmentStorageObject obj = new HangingSegmentStorageObject(content, false);
        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            try (
                CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                    reader,
                    obj,
                    List.of("line"),
                    50,
                    4,
                    exec,
                    null,
                    false,
                    true,
                    null,
                    4,
                    null
                )
            ) {
                assertTrue("segment read must park", obj.awaitParked(5, TimeUnit.SECONDS));
                assertEquals("probes must not have aborted parked workers", 0, obj.abortCalls());
                long startNanos = System.nanoTime();
                iter.close();
                long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                assertThat("close abort must be prompt", elapsedMs, Matchers.lessThan(5_000L));
                assertThat(obj.abortCalls(), Matchers.greaterThanOrEqualTo(1));
                assertEquals("no segment stream may remain open", 0, obj.currentOpen());
            }
        } finally {
            exec.shutdown();
            assertTrue(exec.awaitTermination(15, TimeUnit.SECONDS));
        }
    }

    /**
     * Hung {@code newStream} (no stream returned yet) is cancelled only by {@link StorageObject#close()}.
     * Closing a registered stream cannot unblock this path.
     */
    public void testCloseCancelsHungSegmentNewStream() throws Exception {
        byte[] content = repeatedLines(400);
        LineFormatReader reader = new LineFormatReader(blockFactory());
        assertThat(
            "test needs a genuinely multi-segment file or it hits the single-stream fallback",
            ParallelParsingCoordinator.computeSegments(reader, new InMemoryStorageObject(content), content.length, 4, 1).size(),
            Matchers.greaterThan(1)
        );
        HangingSegmentStorageObject obj = new HangingSegmentStorageObject(content, false, true);
        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            try (
                CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                    reader,
                    obj,
                    List.of("line"),
                    50,
                    4,
                    exec,
                    null,
                    false,
                    true,
                    null,
                    4,
                    null
                )
            ) {
                assertTrue("segment newStream must park", obj.awaitParked(5, TimeUnit.SECONDS));
                long startNanos = System.nanoTime();
                iter.close();
                long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
                assertThat("close must cancel hung newStream promptly", elapsedMs, Matchers.lessThan(5_000L));
                assertEquals("hung open must not leave a stream registered", 0, obj.currentOpen());
            }
        } finally {
            exec.shutdown();
            assertTrue(exec.awaitTermination(15, TimeUnit.SECONDS));
        }
    }

    /**
     * Wiring test for {@code reader.pool.rejected}: when the parser executor refuses a segment submission
     * ({@link RejectedExecutionException} — a saturated or shutting-down pool), the coordinator records one
     * {@code reader.pool.rejected} event per rejected segment on the attached {@link ExternalSourceMetrics}.
     * Drives the real {@code submitSegment} rejection path against a registry-backed holder (no mocks) and
     * asserts the observable registry counter, not just that the read fails. The end-to-end integration test
     * cannot force this deterministically, so this unit test is the coverage for the counter.
     */
    public void testReaderPoolRejectionRecordsReaderPoolRejected() throws Exception {
        StringBuilder sb = new StringBuilder();
        int lineCount = 200;
        for (int i = 0; i < lineCount; i++) {
            sb.append("line-").append(String.format(java.util.Locale.ROOT, "%04d", i)).append("\n");
        }
        byte[] contentBytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(contentBytes);
        LineFormatReader reader = new LineFormatReader(blockFactory());

        // The fixture must be genuinely multi-segment, else the coordinator takes the single-threaded fallback
        // that never submits to the executor (and so never rejects).
        assertThat(
            "test needs a multi-segment file to reach the executor submission path",
            ParallelParsingCoordinator.computeSegments(reader, obj, contentBytes.length, 4, 1).size(),
            Matchers.greaterThan(1)
        );

        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(registry);
        // An executor that refuses every submission, exactly as a saturated / shutting-down parser pool would.
        Executor rejecting = command -> { throw new RejectedExecutionException("parser pool saturated"); };

        CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
            reader,
            obj,
            List.of("line"),
            50,
            4,
            rejecting,
            null,
            true,
            true,
            null,
            0L,
            ParallelParsingCoordinator.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            -1L,
            StripeColumnScope.PROJECTED,
            FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
            false,
            metrics
        );
        // Every segment submission is rejected: firstError is set and draining surfaces it. We only assert the
        // telemetry moved; the surfaced failure is expected.
        expectThrows(Exception.class, () -> {
            try (iter) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        });

        long rejected = registry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.READER_POOL_REJECTED_TOTAL)
            .stream()
            .mapToLong(Measurement::getLong)
            .sum();
        assertThat("a rejected parser-segment submission must bump reader.pool.rejected", rejected, Matchers.greaterThanOrEqualTo(1L));
    }

    public void testParallelReadPropagatesError() throws Exception {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 100; i++) {
            sb.append("line-").append(i).append("\n");
        }
        String content = sb.toString();
        StorageObject obj = new InMemoryStorageObject(content.getBytes(StandardCharsets.UTF_8));
        FailingFormatReader reader = new FailingFormatReader(blockFactory(), 5);

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 10, 4, exec);

            RuntimeException ex = expectThrows(RuntimeException.class, () -> {
                try (iter) {
                    while (iter.hasNext()) {
                        Page page = iter.next();
                        page.releaseBlocks();
                    }
                }
            });
            assertTrue(
                "Should contain the injected error message",
                ex.getMessage().contains("injected") || (ex.getCause() != null && ex.getCause().getMessage().contains("injected"))
            );
        } finally {
            exec.shutdown();
        }
    }

    /**
    * Pins the production wiring for on the parallel coordinator: a worker
     * IOException surfaces as a typed {@link ExternalClientException} at the iterator's {@code hasNext()}
     * boundary (mirroring {@code CsvFormatReader} / {@code NdJsonPageIterator}), the coordinator stores it
     * in {@code firstError}, and {@code checkError()}'s {@code surface()} passes it through unchanged so the
     * 400 status survives end-to-end instead of being downgraded to a generic 500 wrapper.
     */
    public void testParallelReadSurfacesIoFailureAsExternalClientException() throws Exception {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 100; i++) {
            sb.append("line-").append(i).append("\n");
        }
        StorageObject obj = new InMemoryStorageObject(sb.toString().getBytes(StandardCharsets.UTF_8));
        FailingFormatReader reader = new FailingFormatReader(blockFactory(), 5);

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 10, 4, exec);

            RuntimeException ex = expectThrows(RuntimeException.class, () -> {
                try (iter) {
                    while (iter.hasNext()) {
                        iter.next().releaseBlocks();
                    }
                }
            });
            assertThat(
                "iterator-boundary IOException must surface as a typed ExternalClientException, not a generic RuntimeException",
                ex,
                Matchers.instanceOf(ExternalClientException.class)
            );
            assertEquals(
                "ExternalClientException must classify as HTTP 400 so the read failure stops being labeled as a server fault",
                RestStatus.BAD_REQUEST,
                ExceptionsHelper.status(ex)
            );
            assertNull("the IOException must not be chained to prevent caused_by leaks", ex.getCause());
            assertThat("the injected detail must survive end-to-end", ex.getMessage(), Matchers.containsString("injected"));
        } finally {
            exec.shutdown();
        }
    }

    /**
     * Verifies the per-segment context flags set by {@link ParallelParsingCoordinator}:
     * <ul>
     *   <li>Exactly one segment owns the file's leading bytes ({@code firstSplit=true}).</li>
     *   <li>Exactly one segment runs to file end ({@code lastSplit=true}); non-final segments must
     *       not be marked lastSplit so codecs/readers correctly handle the segment-boundary tail.</li>
     *   <li>Every segment is {@code recordAligned=true} so line-oriented readers can skip the
     *       leading-partial-line trim that byte-range macro-splits otherwise need.</li>
     * </ul>
     */
    public void testParseSegmentSetsExpectedSplitFlags() throws Exception {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 200; i++) {
            sb.append("line-").append(String.format(java.util.Locale.ROOT, "%04d", i)).append("\n");
        }
        byte[] content = sb.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(content);
        BlockFactory blockFactory = blockFactory();
        ContextCapturingLineReader reader = new ContextCapturingLineReader(blockFactory);

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 50, 4, exec);
            try (iter) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        } finally {
            exec.shutdown();
        }

        List<FormatReadContext> seen;
        synchronized (reader.contexts) {
            seen = new ArrayList<>(reader.contexts);
        }
        assertTrue("Expected at least 2 segments, recorded " + seen.size(), seen.size() >= 2);
        int firstSplitCount = 0;
        int lastSplitCount = 0;
        for (int i = 0; i < seen.size(); i++) {
            FormatReadContext ctx = seen.get(i);
            if (ctx.firstSplit()) {
                firstSplitCount++;
            }
            if (ctx.lastSplit()) {
                lastSplitCount++;
            }
            assertTrue("segment[" + i + "] must have recordAligned=true", ctx.recordAligned());
        }
        assertEquals("exactly one segment must own the file's leading bytes", 1, firstSplitCount);
        assertEquals("exactly one segment must run to file end", 1, lastSplitCount);
    }

    public void testParseSegmentHonorsNonLeadingMacroSplitFirstFlag() throws Exception {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 200; i++) {
            sb.append("line-").append(String.format(java.util.Locale.ROOT, "%04d", i)).append("\n");
        }
        byte[] content = sb.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(content);
        BlockFactory blockFactory = blockFactory();
        ContextCapturingLineReader reader = new ContextCapturingLineReader(blockFactory);

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                reader,
                obj,
                List.of("line"),
                50,
                4,
                exec,
                null,
                true,
                false
            );
            try (iter) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        } finally {
            exec.shutdown();
        }

        List<FormatReadContext> seen;
        synchronized (reader.contexts) {
            seen = new ArrayList<>(reader.contexts);
        }
        assertTrue("Expected at least 2 segments, recorded " + seen.size(), seen.size() >= 2);
        int firstSplitCount = 0;
        int lastSplitCount = 0;
        for (FormatReadContext ctx : seen) {
            if (ctx.firstSplit()) {
                firstSplitCount++;
            }
            if (ctx.lastSplit()) {
                lastSplitCount++;
            }
            assertTrue("non-leading macro split still starts on a record boundary", ctx.recordAligned());
        }
        assertEquals("non-leading macro split must not mark any parallel segment as firstSplit", 0, firstSplitCount);
        assertEquals("exactly one segment must run to file end", 1, lastSplitCount);
    }

    /**
     * Files smaller than {@code 2 * minimumSegmentSize()} fall back to single-threaded reading;
     * the coordinator skips segment computation and forwards the original {@link StorageObject}
     * directly.
     */
    public void testFallsBackToSingleThreadedReadWhenFileTooSmall() throws Exception {
        // 64 KiB minimum vs ~21 byte fixture: file is far below `2 * minSegmentSize`, must fall
        // back to a whole-file read instead of fanning out across the executor.
        byte[] content = "line-a\nline-b\nline-c\n".getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(content);
        ContextRecordingFormatReader reader = new ContextRecordingFormatReader(blockFactory(), 64 * 1024);

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 100, 4, exec);
            try (iter) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        } finally {
            exec.shutdown();
        }

        List<FormatReadContext> seen = reader.contexts();
        assertEquals("Below the 2*minSegmentSize threshold, parallelRead must call read() exactly once", 1, seen.size());
        // Single-threaded fallback uses the baseCtx with the builder's defaults (firstSplit=true,
        // lastSplit=true) - the file is read whole, so it is by definition both the first and last
        // split. The parallel path sets the same flags but only after slicing.
        FormatReadContext only = seen.get(0);
        assertTrue("Whole-file fallback path must mark firstSplit=true", only.firstSplit());
        assertTrue("Whole-file fallback path must mark lastSplit=true", only.lastSplit());
    }

    /**
     * Regression: {@code COUNT(*)} passes empty projected columns; parallel segment workers must
     * still see the file column width via metadata-bound schema (otherwise structural validation
     * compares rows against schema size 0).
     */
    public void testParallelReadEmptyProjectionInfersCsvSchemaBeforeSegments() throws Exception {
        String header = "a,b,c\n";
        String row = "1,2,3\n";
        StringBuilder sb = new StringBuilder(header);
        while (sb.length() < 3 * 1024 * 1024) {
            sb.append(row);
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(bytes);
        // Plain mode: the parallel-segment path applies to strided-safe CSV. Default/quoted CSV is now routed
        // to the whole-file sequential reader and would be rejected by computeSegments' strided-probing guard.
        SegmentableFormatReader reader = (SegmentableFormatReader) new CsvFormatReader(blockFactory()).withConfig(Map.of("mode", "plain"));

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of(), 500, 4, exec);
            long rows = 0;
            try (iter) {
                while (iter.hasNext()) {
                    Page p = iter.next();
                    rows += p.getPositionCount();
                    p.releaseBlocks();
                }
            }
            assertTrue(rows > 0);
        } finally {
            exec.shutdown();
        }
    }

    /**
     * COUNT(*) on a file-leading split already carries the coordinator pin. Execution must not sample
     * the object. File width then comes from {@code FormatReadContext.readSchema}; this test does not
     * wrap the reader to observe {@code withSchema} separately.
     */
    public void testParallelReadEmptyProjectionWithReadSchemaSkipsLeaderMetadata() throws Exception {
        String header = "a,b,c\n";
        String row = "1,2,3\n";
        StringBuilder sb = new StringBuilder(header);
        while (sb.length() < 3 * 1024 * 1024) {
            sb.append(row);
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        long headerBytes = header.getBytes(StandardCharsets.UTF_8).length;
        long rowBytes = row.getBytes(StandardCharsets.UTF_8).length;
        assertEquals("fixture must be complete rows only", 0, (bytes.length - headerBytes) % rowBytes);
        long expectedRows = (bytes.length - headerBytes) / rowBytes;
        NoArgStreamCountingStorageObject obj = new NoArgStreamCountingStorageObject(bytes);
        SegmentableFormatReader reader = (SegmentableFormatReader) new CsvFormatReader(blockFactory()).withConfig(Map.of("mode", "plain"));
        assertTrue(
            "payload must exceed 2*minimumSegmentSize so sequential fallback cannot open no-arg newStream",
            bytes.length > 2L * reader.minimumSegmentSize()
        );
        List<DatasetField> readSchema = List.of(
            datasetColumn("a", DataType.INTEGER, false),
            datasetColumn("b", DataType.INTEGER, false),
            datasetColumn("c", DataType.INTEGER, false)
        );

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                reader,
                obj,
                List.of(),
                500,
                4,
                exec,
                null,
                true,
                true,
                readSchema,
                0L
            );
            long rows = 0;
            try (iter) {
                while (iter.hasNext()) {
                    Page p = iter.next();
                    rows += p.getPositionCount();
                    p.releaseBlocks();
                }
            }
            assertEquals("pinned leader must not open an unranged GET", 0, obj.noArgOpens());
            assertEquals("pinned schema must not open a schema-sample range", 0, obj.sampleRangeOpens());
            assertEquals(expectedRows, rows);
        } finally {
            exec.shutdown();
        }
    }

    /**
     * Empty {@code List.of()} is a present pin that must still infer. The sample is a ranged prefix,
     * not an unranged GET. File width comes from inference, not width 0.
     */
    public void testParallelReadEmptyProjectionEmptyReadSchemaStillInfersLeaderMetadata() throws Exception {
        String header = "a,b,c\n";
        String row = "1,2,3\n";
        StringBuilder sb = new StringBuilder(header);
        while (sb.length() < 3 * 1024 * 1024) {
            sb.append(row);
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        long headerBytes = header.getBytes(StandardCharsets.UTF_8).length;
        long rowBytes = row.getBytes(StandardCharsets.UTF_8).length;
        assertEquals("fixture must be complete rows only", 0, (bytes.length - headerBytes) % rowBytes);
        long expectedRows = (bytes.length - headerBytes) / rowBytes;
        NoArgStreamCountingStorageObject obj = new NoArgStreamCountingStorageObject(bytes);
        SegmentableFormatReader reader = (SegmentableFormatReader) new CsvFormatReader(blockFactory()).withConfig(Map.of("mode", "plain"));
        assertTrue(
            "payload must exceed 2*minimumSegmentSize so sequential fallback cannot open no-arg newStream",
            bytes.length > 2L * reader.minimumSegmentSize()
        );

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                reader,
                obj,
                List.of(),
                500,
                4,
                exec,
                null,
                true,
                true,
                List.of(),
                0L
            );
            long rows = 0;
            try (iter) {
                while (iter.hasNext()) {
                    Page p = iter.next();
                    rows += p.getPositionCount();
                    p.releaseBlocks();
                }
            }
            assertEquals("schema sample must not open an unranged GET", 0, obj.noArgOpens());
            assertEquals("empty pin must still open the schema-sample range", 1, obj.sampleRangeOpens());
            assertEquals(expectedRows, rows);
        } finally {
            exec.shutdown();
        }
    }

    public void testParallelReadEmptyProjectionNonLeadingCsvMacroSplitSkipsMetadataRebind() throws Exception {
        String header = "a,b,c\n";
        StringBuilder sb = new StringBuilder(header);
        while (sb.length() < 3 * 1024 * 1024) {
            sb.append("1,2,3\n");
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        InMemoryStorageObject full = new InMemoryStorageObject(bytes);
        long headerBytes = header.getBytes(StandardCharsets.UTF_8).length;
        long bodyLength = bytes.length - headerBytes;
        assertTrue("payload must exceed 2*minimumSegmentSize for parallel parsing", bodyLength > 2 * 1024 * 1024);
        StorageObject nonLeadingRange = new RangeStorageObject(full, headerBytes, bodyLength);

        // Plain mode: non-leading macro-splits only exist for strided-safe CSV. Default/quoted CSV is read
        // whole-file and would be rejected by computeSegments' strided-probing guard.
        SegmentableFormatReader base = (SegmentableFormatReader) new CsvFormatReader(blockFactory()).withConfig(Map.of("mode", "plain"));
        SourceMetadata meta = base.metadata(full);
        SegmentableFormatReader withSchema = (SegmentableFormatReader) base.withSchema(meta.schema());

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                withSchema,
                nonLeadingRange,
                List.of(),
                500,
                4,
                exec,
                null,
                true,
                false
            );
            long rows = 0;
            try (iter) {
                while (iter.hasNext()) {
                    Page p = iter.next();
                    rows += p.getPositionCount();
                    p.releaseBlocks();
                }
            }
            assertTrue(rows > 0);
        } finally {
            exec.shutdown();
        }
    }

    /**
     * Regression: a non-leading record-aligned macro-split must set {@code recordAligned=true}
     * in the fallback context; otherwise CsvFormatReader drops the first data row (treats it as
     * a partial-line fragment from the previous split). Validates both paths and asserts the
     * row-count difference.
     */
    public void testCsvNonLeadingMacroSplitRecordAlignedPreservesAllRows() throws Exception {
        String header = "a,b,c\n";
        int dataRows = 20;
        StringBuilder sb = new StringBuilder(header);
        for (int i = 0; i < dataRows; i++) {
            sb.append("1,2,3\n");
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        InMemoryStorageObject full = new InMemoryStorageObject(bytes);
        long headerBytes = header.getBytes(StandardCharsets.UTF_8).length;
        long bodyLength = bytes.length - headerBytes;
        StorageObject nonLeadingRange = new RangeStorageObject(full, headerBytes, bodyLength);

        CsvFormatReader base = new CsvFormatReader(blockFactory());
        SourceMetadata meta = base.metadata(full);
        CsvFormatReader withSchema = base.withSchema(meta.schema());

        long rowsWithRecordAligned = countCsvRows(withSchema, nonLeadingRange, List.of("a", "b", "c"), false, true);
        long rowsWithoutRecordAligned = countCsvRows(withSchema, nonLeadingRange, List.of("a", "b", "c"), false, false);

        assertEquals("recordAligned=true must preserve all data rows", dataRows, rowsWithRecordAligned);
        assertTrue(
            "recordAligned=false drops the first row (treats it as partial-line fragment)",
            rowsWithoutRecordAligned < rowsWithRecordAligned
        );
    }

    /**
     * Regression: the coordinator's fallback path must pass recordAligned through to the
     * reader even when parallelism is 1 (openWithParallelism returns null). This validates
     * the single-threaded CSV read of a non-leading macro-split.
     */
    public void testCsvNonLeadingMacroSplitSingleThreadPreservesRows() throws Exception {
        String header = "x,y\n";
        int dataRows = 50;
        StringBuilder sb = new StringBuilder(header);
        for (int i = 0; i < dataRows; i++) {
            sb.append(i).append(",").append(i * 10).append("\n");
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        InMemoryStorageObject full = new InMemoryStorageObject(bytes);
        long headerBytes = header.getBytes(StandardCharsets.UTF_8).length;
        StorageObject nonLeadingRange = new RangeStorageObject(full, headerBytes, bytes.length - headerBytes);

        CsvFormatReader base = new CsvFormatReader(blockFactory());
        SourceMetadata meta = base.metadata(full);
        CsvFormatReader withSchema = base.withSchema(meta.schema());

        long rowsAligned = countCsvRows(withSchema, nonLeadingRange, List.of("x", "y"), false, true);
        assertEquals("all data rows must be read with recordAligned=true", dataRows, rowsAligned);
    }

    private static long countCsvRows(
        CsvFormatReader reader,
        StorageObject object,
        List<String> projectedColumns,
        boolean firstSplit,
        boolean recordAligned
    ) throws IOException {
        FormatReadContext ctx = FormatReadContext.builder()
            .projectedColumns(projectedColumns)
            .batchSize(100)
            .firstSplit(firstSplit)
            .lastSplit(true)
            .recordAligned(recordAligned)
            .build();
        long rows = 0;
        try (CloseableIterator<Page> iter = reader.read(object, ctx)) {
            while (iter.hasNext()) {
                Page p = iter.next();
                rows += p.getPositionCount();
                p.releaseBlocks();
            }
        }
        return rows;
    }

    /**
     * Partial projection (selecting 1 of 3 columns) on a non-leading record-aligned macro-split
     * must return the correct row count and exactly one block per page (the projected column).
     */
    public void testCsvNonLeadingMacroSplitPartialProjectionReturnsOneColumn() throws Exception {
        String header = "a,b,c\n";
        int dataRows = 60;
        StringBuilder sb = new StringBuilder(header);
        for (int i = 0; i < dataRows; i++) {
            sb.append(i).append(",val").append(i).append(",end").append(i).append("\n");
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        InMemoryStorageObject full = new InMemoryStorageObject(bytes);
        long headerBytes = header.getBytes(StandardCharsets.UTF_8).length;
        StorageObject nonLeadingRange = new RangeStorageObject(full, headerBytes, bytes.length - headerBytes);

        CsvFormatReader base = new CsvFormatReader(blockFactory());
        SourceMetadata meta = base.metadata(full);
        CsvFormatReader withSchema = base.withSchema(meta.schema());

        FormatReadContext ctx = FormatReadContext.builder()
            .projectedColumns(List.of("b"))
            .batchSize(100)
            .firstSplit(false)
            .lastSplit(true)
            .recordAligned(true)
            .build();

        long rows = 0;
        try (CloseableIterator<Page> iter = withSchema.read(nonLeadingRange, ctx)) {
            while (iter.hasNext()) {
                Page p = iter.next();
                assertEquals("partial projection must yield exactly 1 block per page", 1, p.getBlockCount());
                rows += p.getPositionCount();
                p.releaseBlocks();
            }
        }
        assertEquals("all data rows must be returned with partial projection", dataRows, rows);
    }

    /**
     * When {@code metadata()} returns null on a non-leading split with empty projection and
     * {@code splitIncludesFileLeader=false}, the coordinator must not crash — it should proceed
     * without schema binding and still produce rows via the reader's own inference.
     */
    public void testParallelReadNullMetadataNonLeadingSplitDoesNotCrash() throws Exception {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 200; i++) {
            sb.append("line-").append(String.format(java.util.Locale.ROOT, "%04d", i)).append("\n");
        }
        byte[] content = sb.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject obj = new InMemoryStorageObject(content);
        LineFormatReader reader = new LineFormatReader(blockFactory());

        assertNull("precondition: LineFormatReader.metadata() returns null", reader.metadata(obj));

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of(), 50, 4, exec, null, true, false);
            long rows = 0;
            try (iter) {
                while (iter.hasNext()) {
                    Page p = iter.next();
                    rows += p.getPositionCount();
                    p.releaseBlocks();
                }
            }
            assertTrue("reader with null metadata must still produce rows", rows > 0);
        } finally {
            exec.shutdown();
        }
    }

    /**
     * As-ready emission (the root-fix behaviour): a later segment whose reader finishes quickly must be
     * emitted before an earlier segment that is artificially slowed. If pages were still gated on segment
     * order, the first row out would belong to segment 0 and this would fail.
     * <p>
     * The first-split segment (segment 0) stalls before producing its first page; every other segment runs
     * at full speed. With the cap wide enough for both to be open at once, a later segment must reach the
     * consumer first. Rows are prefixed with their segment's start offset so the test can tell which segment
     * emitted them.
     */
    public void testEmitsReadySegmentBeforeSlowerEarlierSegment() throws Exception {
        int rows = 800;
        byte[] content = repeatedLines(rows);
        InMemoryStorageObject obj = new InMemoryStorageObject(content);

        // Sanity: confirm the fixture is genuinely multi-segment so "later segment" is meaningful.
        int segmentCount = ParallelParsingCoordinator.computeSegments(new LineFormatReader(blockFactory()), obj, content.length, 4, 1)
            .size();
        assertThat("test needs multiple segments", segmentCount, Matchers.greaterThan(1));

        // Segment 0 (the file-leader split) blocks before emitting any page until the consumer has already
        // pulled a page. Because the blocked leader has enqueued nothing, that first page can only have come
        // from a later segment — proving as-ready emission deterministically, with no enqueue race. A
        // regressed in-order implementation would gate every page behind the blocked leader and time out.
        CountDownLatch leaderRelease = new CountDownLatch(1);
        FirstSegmentStallingReader reader = new FirstSegmentStallingReader(blockFactory(), leaderRelease);

        ExecutorService exec = Executors.newFixedThreadPool(4);
        String firstLineEmitted = null;
        try {
            try (
                CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                    reader,
                    obj,
                    List.of("line"),
                    50,
                    4,
                    exec,
                    null,
                    false,
                    true,
                    null,
                    4 // wide window so the slowed segment 0 and a fast later segment are open together
                )
            ) {
                while (iter.hasNext()) {
                    Page p = iter.next();
                    if (firstLineEmitted == null && p.getPositionCount() > 0) {
                        BytesRefBlock block = (BytesRefBlock) p.getBlock(0);
                        firstLineEmitted = block.getBytesRef(block.getFirstValueIndex(0), new BytesRef()).utf8ToString();
                        // First page is in hand while the leader is still blocked — now let the leader proceed.
                        leaderRelease.countDown();
                    }
                    p.releaseBlocks();
                }
            }
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }

        // The leader segment owns the file's leading bytes, hence line-00000. It is structurally blocked from
        // emitting until a later segment has produced a page, so the first page reaching the consumer cannot
        // be the leader's: the first line out must not be line-00000. Under strict segment-order emission it
        // would have been (and the read would have deadlocked on the stalled leader instead).
        assertNotNull("expected at least one page", firstLineEmitted);
        assertThat(
            "first emitted row must come from a later segment, not the stalled leader",
            firstLineEmitted,
            Matchers.not(Matchers.equalTo("line-00000"))
        );
    }

    /**
     * Readiness contract, "parks while parsing" branch: with every segment worker blocked in {@code read()}
     * (segments still parsing) and the shared queue empty, {@link CloseableIterator#waitForReady()} must NOT
     * complete synchronously. Once production is released and the first page is enqueued, the parked listener
     * must fire via {@code signalReady()}. This is the honest-readiness signal that lets {@code drainHotPath}
     * yield its scarce consumer-pool thread instead of blocking inside {@link CloseableIterator#hasNext()} for
     * the whole segment read (the fast-follow to #153074 for the uncompressed seekable path).
     */
    public void testWaitForReadyParksWhileParsingThenSignalsOnPage() throws Exception {
        byte[] content = repeatedLines(400);
        InMemoryStorageObject obj = new InMemoryStorageObject(content);
        assertThat(
            "test needs a genuinely multi-segment file or it hits the single-stream fallback (no AsReadyParallelIterator)",
            ParallelParsingCoordinator.computeSegments(new LineFormatReader(blockFactory()), obj, content.length, 4, 1).size(),
            Matchers.greaterThan(1)
        );

        CountDownLatch readEntered = new CountDownLatch(1);
        CountDownLatch producePermit = new CountDownLatch(1);
        GatedReadLineReader reader = new GatedReadLineReader(blockFactory(), readEntered, producePermit);

        ExecutorService exec = Executors.newFixedThreadPool(6);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 50, 4, exec);
            // A segment worker has entered read() and is blocked before producing any page: segments are
            // parsing, remainingSegments is still full, and the shared queue is empty.
            assertTrue("a segment worker must have entered read()", readEntered.await(10, TimeUnit.SECONDS));
            SubscribableListener<Void> ready = iter.waitForReady();
            assertFalse("waitForReady must NOT complete while segments parse with an empty queue", ready.isDone());

            // Release production: the first successful sharedQueue.offer fires signalReady, completing the listener.
            producePermit.countDown();
            assertBusy(() -> assertTrue("ready listener must fire once a page is enqueued", ready.isDone()), 10, TimeUnit.SECONDS);

            try (iter) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        } finally {
            producePermit.countDown();
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    /**
     * Readiness contract, "EOF" branch: once every segment has finished and the shared queue is drained,
     * {@link CloseableIterator#waitForReady()} must be immediately done (terminal EOF) so the drain concludes
     * without a residual wait rather than parking forever.
     */
    public void testWaitForReadyImmediateAtEof() throws Exception {
        byte[] content = repeatedLines(200);
        InMemoryStorageObject obj = new InMemoryStorageObject(content);
        LineFormatReader reader = new LineFormatReader(blockFactory());
        assertThat(
            "test needs a genuinely multi-segment file or it hits the single-stream fallback",
            ParallelParsingCoordinator.computeSegments(reader, obj, content.length, 4, 1).size(),
            Matchers.greaterThan(1)
        );

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 50, 4, exec);
            try (iter) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
                assertTrue(
                    "waitForReady must be immediately done once every segment finished and the queue drained",
                    iter.waitForReady().isDone()
                );
            }
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    /**
     * Readiness contract, "non-terminal segment finish" branch (guards the {@code finishSegment()} signal
     * gate). A leader segment finishes producing <em>no</em> pages while later segments stay blocked in
     * {@code read()}: remainingSegments is still non-zero and the queue is empty, so {@code isReadyNow()} is
     * false and a consumer parked on {@link CloseableIterator#waitForReady()} must stay parked. Signalling on
     * every segment completion (the pre-review shape) would spuriously complete the listener here and drop
     * {@code drainHotPath} into a blocking {@code hasNext()}. Once the later segments are released and enqueue
     * a page, the listener fires.
     */
    public void testWaitForReadyStaysParkedWhenNonTerminalSegmentFinishesEmpty() throws Exception {
        byte[] content = repeatedLines(400);
        InMemoryStorageObject obj = new InMemoryStorageObject(content);
        assertThat(
            "test needs a genuinely multi-segment file",
            ParallelParsingCoordinator.computeSegments(new LineFormatReader(blockFactory()), obj, content.length, 4, 1).size(),
            Matchers.greaterThan(1)
        );

        CountDownLatch leaderFinished = new CountDownLatch(1);
        CountDownLatch releaseRest = new CountDownLatch(1);
        LeaderEmptyRestGatedReader reader = new LeaderEmptyRestGatedReader(blockFactory(), leaderFinished, releaseRest);

        ExecutorService exec = Executors.newFixedThreadPool(6);
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(reader, obj, List.of("line"), 50, 4, exec);
            SubscribableListener<Void> ready = iter.waitForReady();
            assertFalse("waitForReady must NOT complete while segments parse with an empty queue", ready.isDone());

            // The leader segment finishes producing zero pages; the later segments are still blocked in read().
            assertTrue("leader segment must finish", leaderFinished.await(10, TimeUnit.SECONDS));
            // A non-terminal segment finishing must not wake the parked consumer. Give finishSegment() a beat.
            Thread.sleep(200);
            assertFalse("a mid-parse segment finishing with an empty queue must not complete waitForReady", ready.isDone());

            // Release the rest: pages now flow and the listener fires via enqueueOrRelease's signalReady.
            releaseRest.countDown();
            assertBusy(() -> assertTrue("ready listener must fire once a page is enqueued", ready.isDone()), 10, TimeUnit.SECONDS);

            try (iter) {
                while (iter.hasNext()) {
                    iter.next().releaseBlocks();
                }
            }
        } finally {
            releaseRest.countDown();
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    /**
     * Regression for the 200ms EOF tail sleep in {@code AsReadyParallelIterator.takeNextPage()}.
     * Sets a 30s per-instance fallback timeout and proves a parked consumer wakes on the EOF signal
     * comfortably before the fallback timeout rather than sleeping out a poll interval.
     */
    public void testAsReadyConsumerWakesOnEofBeforeTimeout() throws Exception {
        byte[] content = repeatedLines(200);
        InMemoryStorageObject obj = new InMemoryStorageObject(content);
        int segmentCount = ParallelParsingCoordinator.computeSegments(new LineFormatReader(blockFactory()), obj, content.length, 4, 1)
            .size();
        assertThat("test needs a genuinely multi-segment file", segmentCount, Matchers.greaterThan(1));

        long fallbackTimeoutMs = 30_000L;
        long wakeBoundMs = 10_000L;
        int rounds = 3;
        ExecutorService exec = Executors.newFixedThreadPool(segmentCount);
        try {
            for (int r = 0; r < rounds; r++) {
                CountDownLatch allStarted = new CountDownLatch(segmentCount);
                CountDownLatch releaseWorkers = new CountDownLatch(1);
                LineFormatReader reader = new GatedTerminalReader(blockFactory(), allStarted, releaseWorkers, null);
                CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelReadWithFallbackTimeoutsForTesting(
                    reader,
                    obj,
                    List.of("line"),
                    50,
                    segmentCount,
                    exec,
                    fallbackTimeoutMs,
                    fallbackTimeoutMs
                );
                Thread consumer = null;
                try (iter) {
                    assertTrue("all segments should enter read()", allStarted.await(10, TimeUnit.SECONDS));
                    AtomicReference<Boolean> hasNextResult = new AtomicReference<>();
                    AtomicReference<Throwable> consumerError = new AtomicReference<>();
                    CountDownLatch consumerDone = new CountDownLatch(1);
                    consumer = new Thread(() -> {
                        try {
                            hasNextResult.set(iter.hasNext());
                        } catch (Throwable t) {
                            consumerError.set(t);
                        } finally {
                            consumerDone.countDown();
                        }
                    }, "as-ready-eof-consumer-" + r);
                    consumer.start();
                    awaitParkedState(consumer);

                    long releasedAt = System.nanoTime();
                    releaseWorkers.countDown();
                    assertTrue("consumer must wake on EOF before fallback timeout", consumerDone.await(wakeBoundMs, TimeUnit.MILLISECONDS));
                    long wakeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - releasedAt);
                    assertThat(
                        "expected EOF signal to wake consumer well before "
                            + fallbackTimeoutMs
                            + "ms fallback timeout, took "
                            + wakeMs
                            + "ms",
                        wakeMs,
                        Matchers.lessThan(wakeBoundMs)
                    );
                    assertNull("unexpected consumer error: " + consumerError.get(), consumerError.get());
                    assertEquals(Boolean.FALSE, hasNextResult.get());
                } finally {
                    releaseWorkers.countDown();
                    joinThread(consumer);
                }
            }
        } finally {
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    /**
     * Proves a consumer parked in {@code AsReadyParallelIterator.takeNextPage()} wakes on worker
     * failure comfortably before a 30s fallback timeout and surfaces the original failure.
     */
    public void testAsReadyConsumerWakesAndSurfacesError() throws Exception {
        byte[] content = repeatedLines(200);
        InMemoryStorageObject obj = new InMemoryStorageObject(content);
        int segmentCount = ParallelParsingCoordinator.computeSegments(new LineFormatReader(blockFactory()), obj, content.length, 4, 1)
            .size();
        assertThat("test needs a genuinely multi-segment file", segmentCount, Matchers.greaterThan(1));

        long fallbackTimeoutMs = 30_000L;
        long wakeBoundMs = 10_000L;
        CountDownLatch allStarted = new CountDownLatch(segmentCount);
        CountDownLatch releaseWorkers = new CountDownLatch(1);
        LineFormatReader reader = new GatedTerminalReader(blockFactory(), allStarted, releaseWorkers, new IOException("boom-wake"));

        ExecutorService exec = Executors.newFixedThreadPool(segmentCount);
        Thread consumer = null;
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelReadWithFallbackTimeoutsForTesting(
                reader,
                obj,
                List.of("line"),
                50,
                segmentCount,
                exec,
                fallbackTimeoutMs,
                fallbackTimeoutMs
            );
            try (iter) {
                assertTrue("all segments should enter read()", allStarted.await(10, TimeUnit.SECONDS));
                AtomicReference<Throwable> consumerError = new AtomicReference<>();
                CountDownLatch consumerDone = new CountDownLatch(1);
                consumer = new Thread(() -> {
                    try {
                        iter.hasNext();
                    } catch (Throwable t) {
                        consumerError.set(t);
                    } finally {
                        consumerDone.countDown();
                    }
                }, "as-ready-error-consumer");
                consumer.start();
                awaitParkedState(consumer);

                long releasedAt = System.nanoTime();
                releaseWorkers.countDown();
                assertTrue(
                    "consumer must wake on worker failure before fallback timeout",
                    consumerDone.await(wakeBoundMs, TimeUnit.MILLISECONDS)
                );
                long wakeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - releasedAt);
                assertThat(
                    "expected error signal to wake consumer well before "
                        + fallbackTimeoutMs
                        + "ms fallback timeout, took "
                        + wakeMs
                        + "ms",
                    wakeMs,
                    Matchers.lessThan(wakeBoundMs)
                );
                Throwable err = consumerError.get();
                assertNotNull("consumer must surface worker failure", err);
                assertThat(err.toString() + " / " + err.getCause(), Matchers.containsString("boom-wake"));
            }
        } finally {
            releaseWorkers.countDown();
            joinThread(consumer);
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    /**
     * Proves {@code recordError()} signals {@code stateChanged} before calling
     * {@code abortLiveStreams()}, so a slow or draining sibling {@code InputStream.close()} cannot
     * stall a parked {@code AsReadyParallelIterator.hasNext()} for its fallback timeout.
     */
    public void testAsReadyConsumerWakesBeforeBlockingSiblingAbort() throws Exception {
        byte[] content = repeatedLines(200);
        CountDownLatch siblingCloseEntered = new CountDownLatch(1);
        CountDownLatch releaseSiblingClose = new CountDownLatch(1);
        CountDownLatch releaseFailure = new CountDownLatch(1);
        CountDownLatch releaseSiblingWorker = new CountDownLatch(1);
        AtomicBoolean blockCloses = new AtomicBoolean(false);
        StorageObject obj = new InMemoryStorageObject(content) {
            @Override
            public InputStream newStream(long position, long rangeLength) {
                InputStream delegate = super.newStream(position, rangeLength);
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        return delegate.read();
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        return delegate.read(b, off, len);
                    }

                    @Override
                    public void close() throws IOException {
                        if (blockCloses.get()) {
                            siblingCloseEntered.countDown();
                            try {
                                releaseSiblingClose.await(30, TimeUnit.SECONDS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        delegate.close();
                    }
                };
            }
        };

        int segmentCount = ParallelParsingCoordinator.computeSegments(new LineFormatReader(blockFactory()), obj, content.length, 4, 1)
            .size();
        assertThat("test needs a genuinely multi-segment file", segmentCount, Matchers.greaterThan(1));
        CountDownLatch siblingStreamsOpened = new CountDownLatch(segmentCount - 1);

        long fallbackTimeoutMs = 30_000L;
        long wakeBoundMs = 10_000L;
        LineFormatReader reader = new LineFormatReader(blockFactory()) {
            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
                if (context.firstSplit()) {
                    try {
                        if (releaseFailure.await(30, TimeUnit.SECONDS) == false) {
                            throw new IOException("failure gate was never released");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("interrupted waiting for failure gate", e);
                    }
                    throw new IOException("boom-sibling-wake");
                }
                // Gate every non-first worker until cleanup so no extra segment can reach
                // finishSegment() and spuriously signal stateChanged while abortLiveStreams blocks.
                blockCloses.set(true);
                try (InputStream sibling = object.newStream()) {
                    siblingStreamsOpened.countDown();
                    try {
                        releaseSiblingWorker.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return new CloseableIterator<>() {
                    @Override
                    public boolean hasNext() {
                        return false;
                    }

                    @Override
                    public Page next() {
                        throw new IllegalStateException("unexpected next()");
                    }

                    @Override
                    public void close() {}
                };
            }
        };

        ExecutorService exec = Executors.newFixedThreadPool(segmentCount);
        Thread consumer = null;
        CloseableIterator<Page> iter = null;
        try {
            iter = ParallelParsingCoordinator.parallelReadWithFallbackTimeoutsForTesting(
                reader,
                obj,
                List.of("line"),
                50,
                segmentCount,
                exec,
                fallbackTimeoutMs,
                fallbackTimeoutMs
            );
            assertTrue("all sibling streams should open and register", siblingStreamsOpened.await(10, TimeUnit.SECONDS));

            CloseableIterator<Page> finalIter = iter;
            AtomicReference<Throwable> consumerError = new AtomicReference<>();
            CountDownLatch consumerDone = new CountDownLatch(1);
            consumer = new Thread(() -> {
                try {
                    finalIter.hasNext();
                } catch (Throwable t) {
                    consumerError.set(t);
                } finally {
                    consumerDone.countDown();
                }
            }, "as-ready-sibling-abort-consumer");
            consumer.start();
            awaitParkedState(consumer);

            releaseFailure.countDown();
            assertTrue("abortLiveStreams should block inside sibling close", siblingCloseEntered.await(10, TimeUnit.SECONDS));
            assertTrue("consumer must wake before blocking sibling close finishes", consumerDone.await(wakeBoundMs, TimeUnit.MILLISECONDS));
            Throwable err = consumerError.get();
            assertNotNull("consumer must surface worker failure", err);
            assertThat(err.toString() + " / " + err.getCause(), Matchers.containsString("boom-sibling-wake"));
        } finally {
            releaseFailure.countDown();
            releaseSiblingClose.countDown();
            releaseSiblingWorker.countDown();
            if (iter != null) {
                iter.close();
            }
            joinThread(consumer);
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    /**
     * Proves a consumer parked in {@code AsReadyParallelIterator.takeNextPage()} wakes cleanly on
     * {@code close()} while workers are still blocked (so EOF cannot satisfy the wake), comfortably
     * before a 30s fallback timeout.
     */
    public void testAsReadyConsumerWakesOnClose() throws Exception {
        byte[] content = repeatedLines(200);
        InMemoryStorageObject obj = new InMemoryStorageObject(content);
        int segmentCount = ParallelParsingCoordinator.computeSegments(new LineFormatReader(blockFactory()), obj, content.length, 4, 1)
            .size();
        assertThat("test needs a genuinely multi-segment file", segmentCount, Matchers.greaterThan(1));

        long fallbackTimeoutMs = 30_000L;
        long wakeBoundMs = 10_000L;
        CountDownLatch allStarted = new CountDownLatch(segmentCount);
        CountDownLatch releaseWorkers = new CountDownLatch(1);
        LineFormatReader reader = new GatedTerminalReader(blockFactory(), allStarted, releaseWorkers, null);

        ExecutorService exec = Executors.newFixedThreadPool(segmentCount);
        Thread consumer = null;
        Thread closer = null;
        try {
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelReadWithFallbackTimeoutsForTesting(
                reader,
                obj,
                List.of("line"),
                50,
                segmentCount,
                exec,
                fallbackTimeoutMs,
                fallbackTimeoutMs
            );
            assertTrue("all segments should enter read()", allStarted.await(10, TimeUnit.SECONDS));
            AtomicReference<Boolean> hasNextResult = new AtomicReference<>();
            AtomicReference<Throwable> consumerError = new AtomicReference<>();
            CountDownLatch consumerDone = new CountDownLatch(1);
            consumer = new Thread(() -> {
                try {
                    hasNextResult.set(iter.hasNext());
                } catch (Throwable t) {
                    consumerError.set(t);
                } finally {
                    consumerDone.countDown();
                }
            }, "as-ready-close-consumer");
            consumer.start();
            awaitParkedState(consumer);

            // Close on a separate thread while workers remain gated, so only close() can wake the consumer.
            AtomicReference<Throwable> closeError = new AtomicReference<>();
            long closedAt = System.nanoTime();
            closer = new Thread(() -> {
                try {
                    iter.close();
                } catch (Throwable t) {
                    closeError.set(t);
                }
            }, "as-ready-close-caller");
            closer.start();
            assertTrue("consumer must wake on close while workers remain blocked", consumerDone.await(wakeBoundMs, TimeUnit.MILLISECONDS));
            long wakeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closedAt);
            assertThat(
                "expected close signal to wake consumer well before " + fallbackTimeoutMs + "ms fallback timeout, took " + wakeMs + "ms",
                wakeMs,
                Matchers.lessThan(wakeBoundMs)
            );
            assertNull("unexpected consumer error on close: " + consumerError.get(), consumerError.get());
            assertEquals(Boolean.FALSE, hasNextResult.get());

            // Now release gated workers so closer's await on worker completion finishes cleanly.
            releaseWorkers.countDown();
            closer.join(10_000L);
            assertFalse("closer thread did not finish after releasing workers", closer.isAlive());
            assertNull("unexpected close error: " + closeError.get(), closeError.get());
        } finally {
            releaseWorkers.countDown();
            joinThread(consumer);
            joinThread(closer);
            exec.shutdown();
            assertTrue("executor did not terminate", exec.awaitTermination(60, TimeUnit.SECONDS));
        }
    }

    private static void awaitParkedState(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            Thread.State state = thread.getState();
            if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING) {
                return;
            }
            Thread.sleep(1);
        }
        fail("expected consumer thread " + thread.getName() + " to park, last state was " + thread.getState());
    }

    private static void joinThread(Thread thread) throws InterruptedException {
        if (thread == null || thread.isAlive() == false) {
            return;
        }
        thread.interrupt();
        thread.join(10_000L);
        assertFalse("thread " + thread.getName() + " did not terminate", thread.isAlive());
    }

    private static final class GatedTerminalReader extends LineFormatReader {
        private final CountDownLatch allStarted;
        private final CountDownLatch releaseWorkers;
        private final IOException failureOnFirst;

        GatedTerminalReader(
            BlockFactory blockFactory,
            CountDownLatch allStarted,
            CountDownLatch releaseWorkers,
            IOException failureOnFirst
        ) {
            super(blockFactory);
            this.allStarted = allStarted;
            this.releaseWorkers = releaseWorkers;
            this.failureOnFirst = failureOnFirst;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            allStarted.countDown();
            try {
                if (releaseWorkers.await(30, TimeUnit.SECONDS) == false) {
                    throw new IOException("gated worker was never released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while waiting on gate", e);
            }
            if (failureOnFirst != null && context.firstSplit()) {
                throw failureOnFirst;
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
    }

    /**
     * Concurrency parity with the streaming sibling ({@code StreamingParallelParsingCoordinatorTests
     * #testConcurrentProducerLoopsOnSharedPoolDoNotDeadlock}), for the uncompressed seekable path.
     * <p>
     * {@code F} concurrent {@link ParallelParsingCoordinator#parallelRead} iterators are drained by a
     * {@code drainHotPath}-mirroring producer loop on a <em>consumer pool of size &lt; F</em>; segment parsing
     * runs on a separate, amply-sized pool. Every segment worker is gated in {@code read()} before producing a
     * page, so at the point of the assertion the queues are empty and all segments are still parsing.
     * <ul>
     *   <li><b>Pre-fix</b> (no {@code waitForReady} override → default immediately-ready): each drain falls
     *       into a blocking {@link CloseableIterator#hasNext()} and pins its consumer-pool thread for the whole
     *       read. With the pool smaller than {@code F}, only {@code poolSize} drains ever start; the rest stay
     *       queued and never begin — so {@code startedLatch} never reaches zero and this times out.</li>
     *   <li><b>Post-fix</b>: each drain parks on {@link CloseableIterator#waitForReady()} and yields its thread,
     *       so all {@code F} drains start on the sub-{@code F} pool. After production is released every drain
     *       resumes and delivers all rows.</li>
     * </ul>
     * As-ready emission does not preserve cross-segment order, so per-file completeness is asserted set-wise.
     */
    public void testConcurrentDrainsOnUndersizedConsumerPoolPark() throws Exception {
        int fileCount = 4;
        int parallelism = 2;
        int openCap = 2;
        int consumerPoolSize = 2; // strictly < fileCount
        int linesPerFile = 400;

        byte[] sample = repeatedLines(linesPerFile);
        assertThat(
            "each file must be genuinely multi-segment to exercise AsReadyParallelIterator",
            ParallelParsingCoordinator.computeSegments(
                new LineFormatReader(blockFactory()),
                new InMemoryStorageObject(sample),
                sample.length,
                parallelism,
                1
            ).size(),
            Matchers.greaterThan(1)
        );

        // Segment workers run here; sized to hold every gated (blocked-in-read) segment plus post-release work.
        ExecutorService parserPool = Executors.newFixedThreadPool(fileCount * parallelism + 4);
        // Deliberately smaller than fileCount: a blocking drain would starve the not-yet-started files.
        ExecutorService consumerPool = Executors.newFixedThreadPool(consumerPoolSize);

        CountDownLatch producePermit = new CountDownLatch(1);
        CountDownLatch startedLatch = new CountDownLatch(fileCount);

        List<CloseableIterator<Page>> iterators = new ArrayList<>();
        List<PlainActionFuture<List<String>>> dones = new ArrayList<>();
        try {
            for (int f = 0; f < fileCount; f++) {
                InMemoryStorageObject obj = new InMemoryStorageObject(repeatedLines(linesPerFile));
                GatedReadLineReader reader = new GatedReadLineReader(blockFactory(), new CountDownLatch(1), producePermit);
                CloseableIterator<Page> it = ParallelParsingCoordinator.parallelRead(
                    reader,
                    obj,
                    List.of("line"),
                    50,
                    parallelism,
                    parserPool,
                    null,
                    false,
                    true,
                    null,
                    openCap,
                    null
                );
                iterators.add(it);
                PlainActionFuture<List<String>> done = new PlainActionFuture<>();
                dones.add(done);
                AtomicBoolean started = new AtomicBoolean();
                List<String> collected = new ArrayList<>();
                consumerPool.execute(() -> drainAsReadyViaProducerLoop(it, consumerPool, started, startedLatch, collected, done));
            }

            // The load-bearing assertion: on a sub-F consumer pool every drain must have STARTED. Pre-fix, the
            // first poolSize drains block in hasNext() and the remainder never run — this times out. Post-fix,
            // they park and free their threads, so all F start even though production is still gated.
            assertBusy(
                () -> assertEquals("a sub-F consumer pool must let all F drains start (park, don't block)", 0L, startedLatch.getCount()),
                15,
                TimeUnit.SECONDS
            );

            // Release production; every drain must now resume via signalReady and deliver all of its rows.
            producePermit.countDown();

            List<String> expected = new ArrayList<>();
            for (int i = 0; i < linesPerFile; i++) {
                expected.add(String.format(java.util.Locale.ROOT, "line-%05d", i));
            }
            Collections.sort(expected);
            for (int f = 0; f < fileCount; f++) {
                List<String> got = dones.get(f).actionGet(TimeValue.timeValueSeconds(30));
                List<String> sorted = new ArrayList<>(got);
                Collections.sort(sorted);
                assertEquals("file " + f + " must deliver every row exactly once (as-ready order)", expected, sorted);
            }
        } finally {
            producePermit.countDown();
            for (CloseableIterator<Page> it : iterators) {
                try {
                    it.close();
                } catch (IOException ignored) {}
            }
            consumerPool.shutdownNow();
            parserPool.shutdownNow();
        }
    }

    /**
     * Mirrors {@code AsyncExternalSourceOperatorFactory#drainHotPath}: parks (yields its pool thread by
     * registering a listener and returning) when the iterator is not ready, resumes on {@code signalReady}.
     * Counts the file's first entry into {@code startedLatch} so the concurrency test can distinguish "all
     * drains started" (post-fix, parking) from "only poolSize drains started" (pre-fix, blocking).
     */
    private static void drainAsReadyViaProducerLoop(
        CloseableIterator<Page> it,
        Executor pool,
        AtomicBoolean started,
        CountDownLatch startedLatch,
        List<String> collected,
        PlainActionFuture<List<String>> done
    ) {
        try {
            if (started.compareAndSet(false, true)) {
                startedLatch.countDown();
            }
            BytesRef scratch = new BytesRef();
            while (true) {
                SubscribableListener<Void> ready = it.waitForReady();
                if (ready.isDone() == false) {
                    ready.addListener(
                        ActionListener.wrap(
                            v -> pool.execute(() -> drainAsReadyViaProducerLoop(it, pool, started, startedLatch, collected, done)),
                            done::onFailure
                        )
                    );
                    return;
                }
                Page p = it.tryAdvance();
                if (p == null) {
                    SubscribableListener<Void> recheck = it.waitForReady();
                    if (recheck.isDone()) {
                        if (it.hasNext() == false) {
                            done.onResponse(collected);
                            return;
                        }
                        p = it.next();
                    } else {
                        recheck.addListener(
                            ActionListener.wrap(
                                v -> pool.execute(() -> drainAsReadyViaProducerLoop(it, pool, started, startedLatch, collected, done)),
                                done::onFailure
                            )
                        );
                        return;
                    }
                }
                BytesRefBlock block = (BytesRefBlock) p.getBlock(0);
                for (int i = 0; i < block.getPositionCount(); i++) {
                    collected.add(block.getBytesRef(block.getFirstValueIndex(i), scratch).utf8ToString());
                }
                p.releaseBlocks();
            }
        } catch (Exception e) {
            done.onFailure(e);
        }
    }

    /**
     * {@link LineFormatReader} variant that blocks every segment's {@code read()} on a shared
     * {@code producePermit} latch before producing any page (counting {@code readEntered} down on entry so a
     * test can observe that a worker is parked in-read). Used by the readiness and concurrency tests to hold
     * the coordinator in the "segments parsing, queue empty" state deterministically.
     */
    private static class GatedReadLineReader extends LineFormatReader {
        private final CountDownLatch readEntered;
        private final CountDownLatch producePermit;

        GatedReadLineReader(BlockFactory blockFactory, CountDownLatch readEntered, CountDownLatch producePermit) {
            super(blockFactory);
            this.readEntered = readEntered;
            this.producePermit = producePermit;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            readEntered.countDown();
            try {
                if (producePermit.await(30, TimeUnit.SECONDS) == false) {
                    throw new IOException("gated reader was never released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while gated in read()", e);
            }
            return super.read(object, context);
        }
    }

    /**
     * {@link LineFormatReader} variant used to isolate a non-terminal segment finish: the leader segment
     * ({@code firstSplit=true}) returns an immediately-exhausted iterator (zero pages) and counts
     * {@code leaderFinished} down on close, while every other segment blocks in {@code read()} on
     * {@code releaseRest}. This holds the coordinator with remainingSegments non-zero and the queue empty
     * right after the leader finishes, so a test can assert {@code waitForReady()} stays parked.
     */
    private static class LeaderEmptyRestGatedReader extends LineFormatReader {
        private final CountDownLatch leaderFinished;
        private final CountDownLatch releaseRest;

        LeaderEmptyRestGatedReader(BlockFactory blockFactory, CountDownLatch leaderFinished, CountDownLatch releaseRest) {
            super(blockFactory);
            this.leaderFinished = leaderFinished;
            this.releaseRest = releaseRest;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            if (context.firstSplit()) {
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
                    public void close() {
                        leaderFinished.countDown();
                    }
                };
            }
            try {
                if (releaseRest.await(30, TimeUnit.SECONDS) == false) {
                    throw new IOException("gated non-leader segment was never released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while gated in read()", e);
            }
            return super.read(object, context);
        }
    }

    /**
     * {@link LineFormatReader} variant where the segment owning the file leader ({@code firstSplit=true})
     * blocks before emitting its first page until a later segment has emitted; every other segment runs at
     * full speed. Proves the coordinator emits pages as they become ready rather than in segment order.
     */
    private static class FirstSegmentStallingReader extends LineFormatReader {
        private final CountDownLatch leaderRelease;
        private final CountDownLatch leaderParked;

        FirstSegmentStallingReader(BlockFactory blockFactory, CountDownLatch leaderRelease) {
            this(blockFactory, leaderRelease, new CountDownLatch(1));
        }

        /** {@code leaderParked} is counted down when the leader reaches the stall, just before it waits on {@code leaderRelease}. */
        FirstSegmentStallingReader(BlockFactory blockFactory, CountDownLatch leaderRelease, CountDownLatch leaderParked) {
            super(blockFactory);
            this.leaderRelease = leaderRelease;
            this.leaderParked = leaderParked;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            boolean isFirstSplit = context.firstSplit();
            CloseableIterator<Page> delegate = super.read(object, context);
            return new CloseableIterator<>() {
                private boolean firstPage = true;

                @Override
                public boolean hasNext() {
                    return delegate.hasNext();
                }

                @Override
                public Page next() {
                    if (firstPage && isFirstSplit) {
                        firstPage = false;
                        // Block the leader before emitting anything until leaderRelease is counted down: by the
                        // consumer after it pulls a page (necessarily from a later segment, since the leader has
                        // enqueued nothing), or by a stream close that releases it, as the failing abort does.
                        // Later segments are never gated and run at full speed.
                        leaderParked.countDown();
                        try {
                            leaderRelease.await(30, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return delegate.next();
                }

                @Override
                public void close() throws IOException {
                    delegate.close();
                }
            };
        }
    }

    /**
     * Records the {@link FormatReadContext} of every {@code read} call so tests can assert the
     * coordinator's per-segment split-flag dispatch behavior. Otherwise behaves like the parent
     * {@link LineFormatReader}.
     */
    private static class ContextCapturingLineReader extends LineFormatReader {
        final List<FormatReadContext> contexts = Collections.synchronizedList(new ArrayList<>());

        ContextCapturingLineReader(BlockFactory blockFactory) {
            super(blockFactory);
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            contexts.add(context);
            return super.read(object, context);
        }
    }

    /**
     * A header read that ran to the end of the leader segment may have been cut mid-record: the header may end past
     * segment 0. Only segment 0 steps over the leading rows and the header, so a later segment would emit them as data.
     * The coordinator reads the file single-shot instead, and that read takes its own header.
     */
    public void testALeaderHeaderThatRanToTheEndOfTheSegmentReadsTheFileSingleShot() throws Exception {
        assertLeaderProbeFallsBackToASingleShotRead(new HeaderReadingLineReader(blockFactory(), HeaderAnswer.READ_TO_END));
    }

    /** The same when the leader segment held no header at all: a skip_rows or comment run longer than the segment. */
    public void testALeaderSegmentWithoutAHeaderReadsTheFileSingleShot() throws Exception {
        assertLeaderProbeFallsBackToASingleShotRead(new HeaderReadingLineReader(blockFactory(), HeaderAnswer.NONE));
    }

    private void assertLeaderProbeFallsBackToASingleShotRead(HeaderReadingLineReader reader) throws Exception {
        InMemoryStorageObject obj = new InMemoryStorageObject(lines(200));

        int rows = readAllWithHeader(reader, obj);

        assertEquals("only the leader range is probed", 1, reader.headerReadsOf.size());
        assertThat(reader.headerReadsOf.get(0), Matchers.instanceOf(HeaderPrefixProbe.class));
        assertEquals("one read, not one per segment", 1, reader.contexts.size());
        FormatReadContext ctx = reader.contexts.get(0);
        assertTrue("the single read owns the file's start", ctx.firstSplit());
        assertNull("and reads its own header", ctx.fileHeaderColumns());
        assertEquals(200, rows);
    }

    /** A header found before the end of the leader segment is the answer: the whole file is not read for it. */
    public void testALeaderHeaderFoundBeforeTheEndOfTheSegmentIsNotReadAgain() throws Exception {
        byte[] content = lines(200);
        HeaderReadingLineReader reader = new HeaderReadingLineReader(blockFactory(), HeaderAnswer.FIRST_LINE);

        readAllWithHeader(reader, new InMemoryStorageObject(content));

        assertEquals("the leader range only", 1, reader.headerReadsOf.size());
        assertThat(reader.headerReadsOf.get(0), Matchers.instanceOf(HeaderPrefixProbe.class));
        assertThat(reader.contexts.size(), Matchers.greaterThan(1));
        for (FormatReadContext ctx : reader.contexts) {
            assertEquals(List.of("line-0000"), ctx.fileHeaderColumns());
        }
    }

    /**
     * Columns the caller already read are handed to every segment, the leader's included. They name the file but say
     * nothing about where its header ends, so the leader range is still probed for that, and only for that.
     */
    public void testHandedHeaderColumnsReachEverySegmentAndTheLeaderIsStillProbed() throws Exception {
        HeaderReadingLineReader reader = new HeaderReadingLineReader(blockFactory(), HeaderAnswer.FIRST_LINE);

        readAllWithHeader(reader, new InMemoryStorageObject(lines(200)), List.of("handed"));

        assertEquals("the leader range only", 1, reader.headerReadsOf.size());
        assertThat(reader.headerReadsOf.get(0), Matchers.instanceOf(HeaderPrefixProbe.class));
        assertThat(reader.contexts.size(), Matchers.greaterThan(1));
        for (FormatReadContext ctx : reader.contexts) {
            assertEquals(List.of("handed"), ctx.fileHeaderColumns());
        }
    }

    /**
     * Handed columns do not keep a file whose header ends past segment 0 segmented: later segments would emit the
     * leading rows and the header as data. The read goes single-shot, as when nothing was handed.
     */
    public void testHandedHeaderColumnsWithTheHeaderPastTheLeaderSegmentReadTheFileSingleShot() throws Exception {
        HeaderReadingLineReader reader = new HeaderReadingLineReader(blockFactory(), HeaderAnswer.NONE);

        int rows = readAllWithHeader(reader, new InMemoryStorageObject(lines(200)), List.of("handed"));

        assertEquals(1, reader.headerReadsOf.size());
        assertEquals("one read, not one per segment", 1, reader.contexts.size());
        assertTrue(reader.contexts.get(0).firstSplit());
        assertEquals(200, rows);
    }

    /**
     * Two arms for the two context builds: per segment, and the single-segment fallback.
     */
    public void testTheConfiguredExtremumWidthReachesEverySegmentContext() throws Exception {
        int narrow = 64;

        ContextCapturingLineReader segmented = new ContextCapturingLineReader(blockFactory());
        readCapturingContexts(segmented, new InMemoryStorageObject(lines(200)), 4, narrow);
        assertThat("fixture must drive the multi-segment path", segmented.contexts.size(), Matchers.greaterThanOrEqualTo(2));
        for (FormatReadContext ctx : segmented.contexts) {
            assertEquals("every segment reads at the configured width", narrow, ctx.statsMaxExtremumBytes());
        }

        ContextCapturingLineReader single = new ContextCapturingLineReader(blockFactory());
        readCapturingContexts(single, new InMemoryStorageObject(lines(200)), 1, narrow);
        assertEquals("the single-segment fallback reads once", 1, single.contexts.size());
        assertEquals(narrow, single.contexts.get(0).statsMaxExtremumBytes());
    }

    private static void readCapturingContexts(ContextCapturingLineReader reader, StorageObject obj, int parallelism, int maxExtremumBytes)
        throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(4);
        try (
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                reader,
                obj,
                List.of("line"),
                50,
                parallelism,
                exec,
                null,
                true,
                true,
                SCHEMA,
                0L,
                ParallelParsingCoordinator.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                -1L,
                StripeColumnScope.PROJECTED,
                maxExtremumBytes,
                true,
                ExternalSourceMetrics.NOOP,
                null,
                ExternalReadCounters.NOOP,
                null,
                null,
                null
            )
        ) {
            while (iter.hasNext()) {
                iter.next().releaseBlocks();
            }
        } finally {
            exec.shutdown();
        }
    }

    private static byte[] lines(int count) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) {
            sb.append("line-").append(String.format(java.util.Locale.ROOT, "%04d", i)).append("\n");
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static int readAllWithHeader(HeaderReadingLineReader reader, StorageObject obj) throws Exception {
        return readAllWithHeader(reader, obj, null);
    }

    private static int readAllWithHeader(HeaderReadingLineReader reader, StorageObject obj, List<String> handedColumns) throws Exception {
        int rows = 0;
        ExecutorService exec = Executors.newFixedThreadPool(4);
        try (
            CloseableIterator<Page> iter = ParallelParsingCoordinator.parallelRead(
                reader,
                obj,
                List.of("line"),
                50,
                4,
                exec,
                null,
                true,
                true,
                SCHEMA,
                0L,
                ParallelParsingCoordinator.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                true,
                ExternalSourceMetrics.NOOP,
                null,
                ExternalReadCounters.NOOP,
                null,
                null,
                handedColumns
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        } finally {
            exec.shutdown();
        }
        return rows;
    }

    /** What {@link HeaderReadingLineReader} makes of a header read. */
    private enum HeaderAnswer {
        /** Reads the first line and stops: a header found inside the range. */
        FIRST_LINE,
        /** Drains the stream, as a reader cut off by the end of a range does. */
        READ_TO_END,
        /** Finds no header line. */
        NONE
    }

    /**
     * A line reader that also reads a header line: it records each object it was asked for the file's columns, and
     * answers as its {@link HeaderAnswer} says.
     */
    private static class HeaderReadingLineReader extends ContextCapturingLineReader {
        final List<StorageObject> headerReadsOf = Collections.synchronizedList(new ArrayList<>());
        private final HeaderAnswer answer;

        HeaderReadingLineReader(BlockFactory blockFactory, HeaderAnswer answer) {
            super(blockFactory);
            this.answer = answer;
        }

        @Override
        public boolean readsHeaderLine() {
            return true;
        }

        @Override
        public List<String> fileHeaderColumns(StorageObject file) throws IOException {
            headerReadsOf.add(file);
            InputStream stream = file.newStream();
            try {
                return switch (answer) {
                    case READ_TO_END -> List.of("bytes=" + stream.readAllBytes().length);
                    case FIRST_LINE -> {
                        byte[] first = new byte[9];
                        assertEquals(first.length, stream.readNBytes(first, 0, first.length));
                        yield List.of(new String(first, StandardCharsets.UTF_8));
                    }
                    case NONE -> List.of();
                };
            } finally {
                file.abortStream(stream);
            }
        }
    }

    private static final BlockFactory TEST_BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    private static BlockFactory blockFactory() {
        return TEST_BLOCK_FACTORY;
    }

    /**
     * Minimal SegmentableFormatReader that scans for newlines.
     */
    private static class NewlineSegmentableReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final long minSegmentSize;

        NewlineSegmentableReader(long minSegmentSize) {
            this.minSegmentSize = minSegmentSize;
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return TestRecordSplitters.newlineSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return minSegmentSize;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            return emptyIterator();
        }

        @Override
        public String formatName() {
            return "test-newline";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".txt");
        }

        @Override
        public void close() {}
    }

    /**
     * A line-oriented format reader that reads newline-delimited text and produces
     * single-column pages with keyword blocks. Used for testing parallel parsing.
     */
    private static class CountingLineReader extends LineFormatReader {
        final AtomicInteger reads = new AtomicInteger();

        CountingLineReader(BlockFactory blockFactory) {
            super(blockFactory);
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            reads.incrementAndGet();
            return super.read(object, context);
        }
    }

    private static class LineFormatReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final BlockFactory blockFactory;

        LineFormatReader(BlockFactory blockFactory) {
            this.blockFactory = blockFactory;
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return TestRecordSplitters.newlineSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return 1;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            // Mirror production semantics: drop a leading partial record only when the caller has
            // not guaranteed record-alignment. `ParallelParsingCoordinator` now sets
            // `recordAligned=true` for every segment, so `skipFirstLine` is effectively false here.
            boolean skipFirstLine = context.firstSplit() == false && context.recordAligned() == false;
            int batchSize = context.batchSize();
            InputStream stream = object.newStream();
            java.io.BufferedReader br = new java.io.BufferedReader(new java.io.InputStreamReader(stream, StandardCharsets.UTF_8));

            if (skipFirstLine) {
                br.readLine();
            }

            return new BufferingPageIterator() {
                private final List<String> buffer = new ArrayList<>();
                private boolean done = false;

                @Override
                public boolean hasNext() {
                    if (nextPage != null) {
                        return true;
                    }
                    try {
                        nextPage = readBatch();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                    return nextPage != null;
                }

                @Override
                public Page next() {
                    if (hasNext() == false) {
                        throw new java.util.NoSuchElementException();
                    }
                    Page p = nextPage;
                    nextPage = null;
                    return p;
                }

                private Page readBatch() throws IOException {
                    if (done) {
                        return null;
                    }
                    buffer.clear();
                    while (buffer.size() < batchSize) {
                        String line = br.readLine();
                        if (line == null) {
                            done = true;
                            break;
                        }
                        if (line.isEmpty()) {
                            continue;
                        }
                        buffer.add(line);
                    }
                    if (buffer.isEmpty()) {
                        return null;
                    }
                    try (var builder = blockFactory.newBytesRefBlockBuilder(buffer.size())) {
                        for (String s : buffer) {
                            builder.appendBytesRef(new BytesRef(s));
                        }
                        Block block = builder.build();
                        return new Page(buffer.size(), block);
                    }
                }

                @Override
                protected void closeInternal() throws IOException {
                    br.close();
                    stream.close();
                }
            };
        }

        @Override
        public String formatName() {
            return "test-line";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".txt");
        }

        @Override
        public void close() {}
    }

    /**
     * Wraps {@link LineFormatReader} so each segment harvests its piece of every stripe its byte range
     * overlapped through the production {@link StripeStatsHarvester}, handing it to the stripe sink the read
     * context carries — the same close-hook shape as the production {@code CsvFormatReader} /
     * {@code NdJsonPageIterator}, without their per-format column extraction. The geometry is the segment's
     * own: its file-global stats base and the byte length of its range, so sibling segments' pieces tile
     * contiguously exactly as production's do.
     */
    private static class StripePieceLineReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private static final long MTIME = 1_700_000_000_000L;

        private final LineFormatReader delegate;
        private final String path;

        StripePieceLineReader(BlockFactory blockFactory, String path) {
            this.delegate = new LineFormatReader(blockFactory);
            this.path = path;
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
     * Wraps {@link LineFormatReader} so each segment's iterator publishes a per-chunk
     * {@code _stats.*} contribution via {@link ExternalStatsCapture#record} on natural EOF — same
     * close-hook pattern as the production {@code CsvFormatReader} / {@code NdJsonPageIterator}
     * chunk paths. Used by {@link #testParallelReadPropagatesPerSegmentPartialsToSink} to
     * observe whether parallel-parsing worker threads can reach a bound sink.
     */
    private static class StatsPublishingLineReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final LineFormatReader delegate;
        private final String path;

        StatsPublishingLineReader(BlockFactory blockFactory, String path) {
            this.delegate = new LineFormatReader(blockFactory);
            this.path = path;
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
            boolean chunkMode = context.recordAligned();
            CloseableIterator<Page> inner = delegate.read(object, context);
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
            return "test-stats-publishing-line";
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
     * SegmentableFormatReader that records the {@link FormatReadContext} it was handed for each
     * {@link #read} call. Lets tests assert per-segment flag wiring without re-implementing line
     * parsing.
     */
    private static class ContextRecordingFormatReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final BlockFactory blockFactory;
        private final long minSegmentSize;
        private final List<FormatReadContext> contexts = new CopyOnWriteArrayList<>();

        /** Convenience: matches the original test behaviour (force multi-segment even on tiny fixtures). */
        ContextRecordingFormatReader(BlockFactory blockFactory) {
            this(blockFactory, 1);
        }

        ContextRecordingFormatReader(BlockFactory blockFactory, long minSegmentSize) {
            this.blockFactory = blockFactory;
            this.minSegmentSize = minSegmentSize;
        }

        List<FormatReadContext> contexts() {
            return contexts;
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return TestRecordSplitters.newlineSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return minSegmentSize;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            contexts.add(context);
            return new LineFormatReader(blockFactory).read(object, context);
        }

        @Override
        public String formatName() {
            return "test-recording";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".txt");
        }

        @Override
        public void close() {}
    }

    private static CloseableIterator<Page> emptyIterator() {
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

    /**
     * A line-oriented reader that throws after producing a configurable number of lines.
     */
    private static class FailingFormatReader implements SegmentableFormatReader, NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final BlockFactory blockFactory;
        private final int failAfterLines;

        FailingFormatReader(BlockFactory blockFactory, int failAfterLines) {
            this.blockFactory = blockFactory;
            this.failAfterLines = failAfterLines;
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return TestRecordSplitters.newlineSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return 1;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            // See note in the other test fixture: drop a leading partial record only when the caller
            // has not guaranteed record-alignment.
            boolean skipFirstLine = context.firstSplit() == false && context.recordAligned() == false;
            int batchSize = context.batchSize();
            InputStream stream = object.newStream();
            java.io.BufferedReader br = new java.io.BufferedReader(new java.io.InputStreamReader(stream, StandardCharsets.UTF_8));
            if (skipFirstLine) {
                br.readLine();
            }

            return new BufferingPageIterator() {
                private int linesRead = 0;
                private boolean done = false;

                @Override
                public boolean hasNext() {
                    if (nextPage != null) {
                        return true;
                    }
                    try {
                        nextPage = readBatch();
                    } catch (IOException e) {
                        // Mirror the production iterators (CsvFormatReader, NdJsonPageIterator), which surface
                        // a raw IOException as a typed ExternalClientException at the hasNext() boundary so the
                        // 400 status survives into the coordinator's firstError.
                        throw ExternalFailures.surface(e, "Failed to read injected test page");
                    }
                    return nextPage != null;
                }

                @Override
                public Page next() {
                    if (hasNext() == false) {
                        throw new java.util.NoSuchElementException();
                    }
                    Page p = nextPage;
                    nextPage = null;
                    return p;
                }

                private Page readBatch() throws IOException {
                    if (done) {
                        return null;
                    }
                    List<String> buffer = new ArrayList<>();
                    while (buffer.size() < batchSize) {
                        if (linesRead >= failAfterLines) {
                            throw new IOException("injected failure after " + failAfterLines + " lines");
                        }
                        String line = br.readLine();
                        if (line == null) {
                            done = true;
                            break;
                        }
                        if (line.isEmpty()) {
                            continue;
                        }
                        buffer.add(line);
                        linesRead++;
                    }
                    if (buffer.isEmpty()) {
                        return null;
                    }
                    try (var builder = blockFactory.newBytesRefBlockBuilder(buffer.size())) {
                        for (String s : buffer) {
                            builder.appendBytesRef(new BytesRef(s));
                        }
                        Block block = builder.build();
                        return new Page(buffer.size(), block);
                    }
                }

                @Override
                protected void closeInternal() throws IOException {
                    br.close();
                    stream.close();
                }
            };
        }

        @Override
        public String formatName() {
            return "test-failing";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".txt");
        }

        @Override
        public void close() {}
    }

    private static class InMemoryStorageObject extends AbstractTestStorageObject {
        private final byte[] data;

        InMemoryStorageObject(byte[] data) {
            this.data = data;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            return new ByteArrayInputStream(data, (int) position, (int) length);
        }

        @Override
        public long length() {
            return data.length;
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
            return StoragePath.of("mem://test");
        }
    }

    /** Path + a {@code close()} that fails, so the close warning fires on an otherwise ordinary read. */
    private static final class FailingCloseStorageObject extends InMemoryStorageObject {
        private final StoragePath path;

        FailingCloseStorageObject(byte[] data, String path) {
            super(data);
            this.path = StoragePath.of(path);
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public void close() throws IOException {
            // No location in the message: the warning attaches this throwable in full, so a path added here
            // would carry past the redaction.
            throw new IOException("this store cannot close");
        }
    }

    /**
     * Path, plus a leading-segment stream that cannot be released. Only that one fails: a finished worker
     * closes its own stream, and the test abandons the read while the leader is parked, so the throw comes
     * from the abort. The close counts the latch down before throwing, so the abort releases the parked
     * leader itself instead of the surrounding close waiting out the stall.
     */
    private static final class FailingAbortStorageObject extends InMemoryStorageObject {
        private final StoragePath path;
        private final CountDownLatch leaderRelease;

        FailingAbortStorageObject(byte[] data, String path, CountDownLatch leaderRelease) {
            super(data);
            this.path = StoragePath.of(path);
            this.leaderRelease = leaderRelease;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public InputStream newStream(long position, long length) {
            InputStream in = super.newStream(position, length);
            if (position != 0) {
                return in;
            }
            return new FilterInputStream(in) {
                @Override
                public void close() throws IOException {
                    leaderRelease.countDown();
                    // No location in the message: the warning attaches this throwable in full, so a path
                    // added here would carry past the redaction.
                    throw new IOException("this stream cannot be aborted");
                }
            };
        }
    }

    /**
     * Counts unranged {@code newStream()} opens and the schema-sample range. The sample is
     * {@code newStream(0, schemaSampleBytes)}; segment reads are smaller ranges.
     */
    private static class NoArgStreamCountingStorageObject extends InMemoryStorageObject {
        private final AtomicInteger noArgOpens = new AtomicInteger();
        private final AtomicInteger sampleRangeOpens = new AtomicInteger();

        NoArgStreamCountingStorageObject(byte[] data) {
            super(data);
        }

        @Override
        public InputStream newStream() {
            noArgOpens.incrementAndGet();
            return super.newStream();
        }

        @Override
        public InputStream newStream(long position, long length) {
            if (position == 0L && length == ExternalSourceSettings.DEFAULT_SCHEMA_SAMPLE_BYTES.getBytes()) {
                sampleRangeOpens.incrementAndGet();
            }
            return super.newStream(position, length);
        }

        int noArgOpens() {
            return noArgOpens.get();
        }

        int sampleRangeOpens() {
            return sampleRangeOpens.get();
        }
    }

    /**
     * In-memory {@link StorageObject} that records the peak number of positional range streams
     * ({@code newStream(pos,len)}) open at once. Segment workers always read through the positional overload
     * (via {@link RangeStorageObject}), so this captures the concurrently-open-segment count. Each open
     * lingers a few ms so overlapping threads coincide -- a plain delay, not a barrier, so it cannot
     * deadlock. The whole-file {@code newStream()} overload is not counted (segment workers never use it).
     */
    private static class StreamCountingStorageObject extends AbstractTestStorageObject {
        private final byte[] data;
        private final AtomicInteger open = new AtomicInteger();
        private final AtomicInteger peak = new AtomicInteger();
        private final AtomicInteger total = new AtomicInteger();

        StreamCountingStorageObject(byte[] data) {
            this.data = data;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            int now = open.incrementAndGet();
            peak.accumulateAndGet(now, Math::max);
            total.incrementAndGet();
            // Linger so concurrently-open segment streams overlap in time; plain sleep, no barrier.
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new ByteArrayInputStream(data, (int) position, (int) length) {
                private boolean closed = false;

                @Override
                public void close() {
                    if (closed == false) {
                        closed = true;
                        open.decrementAndGet();
                    }
                }
            };
        }

        int peakConcurrent() {
            return peak.get();
        }

        int totalOpens() {
            return total.get();
        }

        /** Currently-open positional range streams (incremented on open, decremented on close). */
        int currentOpen() {
            return open.get();
        }

        @Override
        public long length() {
            return data.length;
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
            return StoragePath.of("mem://stream-counting");
        }
    }

    /**
     * Segment GETs on parser threads park until {@link #close}. Probe opens on the
     * constructing (test) thread read normally so {@code computeSegments} can finish.
     * {@code parkOpen} parks inside {@code newStream} before a stream exists.
     */
    private static final class HangingSegmentStorageObject extends AbstractTestStorageObject {
        private final byte[] data;
        private final boolean failLeader;
        private final Thread testThread = Thread.currentThread();
        private final CountDownLatch parked = new CountDownLatch(1);
        private final CountDownLatch failLeaderNow = new CountDownLatch(1);
        private final ConcurrentMap<InputStream, CountDownLatch> parks = new ConcurrentHashMap<>();
        private final Set<InputStream> probeStreams = ConcurrentHashMap.newKeySet();
        private final AtomicBoolean aborted = new AtomicBoolean();
        private final AtomicInteger abortCalls = new AtomicInteger();
        private final AtomicInteger open = new AtomicInteger();
        private final boolean parkOpen;
        private final CountDownLatch openRelease = new CountDownLatch(1);

        HangingSegmentStorageObject(byte[] data, boolean failLeader) {
            this(data, failLeader, false);
        }

        HangingSegmentStorageObject(byte[] data, boolean failLeader, boolean parkOpen) {
            this.data = data;
            this.failLeader = failLeader;
            this.parkOpen = parkOpen;
        }

        boolean awaitParked(long timeout, TimeUnit unit) throws InterruptedException {
            return parked.await(timeout, unit);
        }

        int abortCalls() {
            return abortCalls.get();
        }

        int currentOpen() {
            return open.get();
        }

        void failLeader() {
            failLeaderNow.countDown();
        }

        @Override
        public InputStream newStream() {
            return newStream(0, data.length);
        }

        @Override
        public InputStream newStream(long position, long length) {
            if (parkOpen && Thread.currentThread() != testThread) {
                parked.countDown();
                try {
                    if (openRelease.await(15, TimeUnit.SECONDS) == false) {
                        throw new UncheckedIOException(new IOException("open was not unblocked by close"));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new UncheckedIOException(new IOException(e));
                }
                throw new UncheckedIOException(new IOException("aborted"));
            }
            open.incrementAndGet();
            int from = Math.toIntExact(position);
            int len = Math.toIntExact(Math.min(length, data.length - from));
            InputStream inner = new ByteArrayInputStream(data, from, Math.max(len, 0));
            FilterInputStream stream = new FilterInputStream(inner) {
                private final AtomicBoolean closed = new AtomicBoolean();

                @Override
                public int read() throws IOException {
                    byte[] one = new byte[1];
                    int n = read(one, 0, 1);
                    return n == -1 ? -1 : (one[0] & 0xFF);
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    if (Thread.currentThread() != testThread) {
                        if (failLeader && position == 0) {
                            try {
                                if (parked.await(5, TimeUnit.SECONDS) == false) {
                                    throw new IOException("sibling did not park before leader fail");
                                }
                                if (failLeaderNow.await(15, TimeUnit.SECONDS) == false) {
                                    throw new IOException("leader fail was not released");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException(e);
                            }
                            if (aborted.get() || closed.get()) {
                                throw new IOException("aborted");
                            }
                            throw new IOException("segment 0 failed");
                        }
                        if (aborted.get() || closed.get()) {
                            throw new IOException("aborted");
                        }
                        CountDownLatch mine = new CountDownLatch(1);
                        parks.put(this, mine);
                        parked.countDown();
                        if (aborted.get() || closed.get()) {
                            parks.remove(this, mine);
                            throw new IOException("aborted");
                        }
                        try {
                            if (mine.await(15, TimeUnit.SECONDS) == false) {
                                throw new IOException("read was not unblocked by abort");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                        throw new IOException("aborted");
                    }
                    return in.read(b, off, len);
                }

                @Override
                public void close() throws IOException {
                    if (closed.compareAndSet(false, true)) {
                        open.decrementAndGet();
                        // The failed leader unwinding its own stream is not an abort: flagging it would let a sibling
                        // that has not yet reached read() fail with "aborted" and win the coordinator's first-error
                        // race before the leader's failure is recorded.
                        if (probeStreams.contains(this) == false && (failLeader && position == 0) == false) {
                            aborted.set(true);
                            abortCalls.incrementAndGet();
                            failLeaderNow.countDown();
                        }
                        CountDownLatch mine = parks.remove(this);
                        if (mine != null) {
                            mine.countDown();
                        }
                    }
                    super.close();
                }
            };
            if (Thread.currentThread() == testThread) {
                probeStreams.add(stream);
            }
            return stream;
        }

        @Override
        public void abortStream(InputStream stream) throws IOException {
            stream.close();
        }

        @Override
        public void close() {
            aborted.set(true);
            failLeaderNow.countDown();
            openRelease.countDown();
            for (CountDownLatch mine : parks.values()) {
                mine.countDown();
            }
            parks.clear();
        }

        @Override
        public long length() {
            return data.length;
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
            return StoragePath.of("mem://hanging-segment");
        }
    }
}
