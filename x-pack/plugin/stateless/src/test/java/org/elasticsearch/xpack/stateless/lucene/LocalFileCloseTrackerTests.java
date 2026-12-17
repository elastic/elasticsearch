/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.lucene;

import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.index.store.PluggableDirectoryMetricsHolder;
import org.elasticsearch.index.store.ThreadLocalDirectoryMetricHolder;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class LocalFileCloseTrackerTests extends ESTestCase {

    public void testSnapshotsAndWindows() throws InterruptedException {
        final var meterRegistry = new RecordingMeterRegistry();
        final var stats = new LocalFileCloseTracker(meterRegistry).newShardStats();

        assertThat(stats.snapshot(), equalTo(LocalFileCloseTracker.Snapshot.EMPTY));

        stats.record(5_000_000L);
        stats.record(20_000_000L);
        final var start = stats.startWindow(Thread.currentThread());
        assertThat(start, equalTo(new LocalFileCloseTracker.Snapshot(2L, 25_000_000L, 20_000_000L, 0L, 0L)));

        // the window only sees what is recorded after the start snapshot, its max is reset at the start, and only the window
        // thread's closes count as on-thread
        stats.record(7_000_000L);
        final var otherThread = new Thread(() -> stats.record(3_000_000L));
        otherThread.start();
        otherThread.join();
        final var window = stats.snapshot().since(start);
        assertThat(window, equalTo(new LocalFileCloseTracker.Snapshot(2L, 10_000_000L, 7_000_000L, 1L, 7_000_000L)));
        assertThat(window.totalMillis(), equalTo(10L));
        assertThat(window.maxMillis(), equalTo(7L));
        assertThat(window.onThreadMillis(), equalTo(7L));

        // after the window nothing is on-thread any more, and a window without a thread counts nothing as on-thread
        stats.endWindow();
        stats.record(1_000_000L);
        final var noThread = stats.startWindow(null);
        stats.record(2_000_000L);
        final var noThreadWindow = stats.snapshot().since(noThread);
        assertThat(noThreadWindow, equalTo(new LocalFileCloseTracker.Snapshot(1L, 2_000_000L, 2_000_000L, 0L, 0L)));
        assertThat(stats.snapshot().onThreadCount(), equalTo(1L));

        // node-wide instruments see every close
        final var histogram = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, LocalFileCloseTracker.CLOSE_TIME_METRIC_IN_SECONDS);
        assertThat(histogram.stream().map(m -> m.getDouble()).toList(), equalTo(List.of(0.005, 0.02, 0.007, 0.003, 0.001, 0.002)));
        final var counter = meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, LocalFileCloseTracker.CLOSE_TOTAL_METRIC);
        assertThat(counter.stream().mapToLong(m -> m.getLong()).sum(), equalTo(6L));
    }

    /// Every local input opened through [IndexDirectory] is counted exactly once, when the delegate input is really closed: not on
    /// clone close, not on slice close, and not for inputs served from the blob cache after the file was uploaded.
    public void testIndexDirectoryCountsOneCloseForEachLocalInput() throws IOException {
        final var meterRegistry = new RecordingMeterRegistry();
        final var tracker = new LocalFileCloseTracker(meterRegistry);
        final Path path = PathUtils.get(createTempDir().toString());
        final var cacheDirectory = new IndexBlobStoreCacheDirectory(mockedCacheService(), null);
        cacheDirectory.setBlobContainer(ignore -> mock(BlobContainer.class));
        try (IndexDirectory directory = new IndexDirectory(FSDirectory.open(path), cacheDirectory, null, true, tracker)) {
            final var stats = directory.localFileCloseStats();
            final String filename = "_0.cfs";
            final byte[] content = randomByteArrayOfLength(between(16, 1024));
            try (IndexOutput output = directory.createOutput(filename, IOContext.DEFAULT)) {
                output.writeBytes(content, content.length);
            }

            // READONCE is what compound-file building and checksumming use; it is rewritten to a DEFAULT context read through NIO
            final IndexInput readOnce = directory.openInput(filename, IOContext.READONCE);
            final IndexInput clone = readOnce.clone();
            final IndexInput slice = readOnce.slice("slice", 0L, content.length / 2);
            clone.close();
            slice.close();
            assertThat("clones and slices do not close the local file", stats.snapshot().count(), equalTo(0L));
            readOnce.close();
            assertThat(stats.snapshot().count(), equalTo(1L));
            assertThat(stats.snapshot().totalNanos(), greaterThan(0L));

            // the prefer-local path (used to serve not-yet-uploaded files to search nodes) counts too
            try (IndexInput preferLocal = directory.openInput(filename, IOContext.DEFAULT.withHints(IndexDirectory.PreferLocalHint.INSTANCE))) {
                preferLocal.readByte();
            }
            assertThat(stats.snapshot().count(), equalTo(2L));

            final var histogram = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.DOUBLE_HISTOGRAM, LocalFileCloseTracker.CLOSE_TIME_METRIC_IN_SECONDS);
            assertThat(histogram, hasSize(2));
            final var counter = meterRegistry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, LocalFileCloseTracker.CLOSE_TOTAL_METRIC);
            assertThat(counter.stream().mapToLong(m -> m.getLong()).sum(), equalTo(2L));
        }
    }

    private static StatelessSharedBlobCacheService mockedCacheService() {
        PluggableDirectoryMetricsHolder<BlobStoreCacheDirectoryMetrics> holder = new ThreadLocalDirectoryMetricHolder<>(
            BlobStoreCacheDirectoryMetrics::new
        );
        final var cacheService = mock(StatelessSharedBlobCacheService.class);
        when(cacheService.metricsHolder()).thenReturn(holder);
        return cacheService;
    }
}
