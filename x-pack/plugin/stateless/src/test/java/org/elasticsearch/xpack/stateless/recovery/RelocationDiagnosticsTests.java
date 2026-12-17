/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.store.PluggableDirectoryMetricsHolder;
import org.elasticsearch.index.store.ThreadLocalDirectoryMetricHolder;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectoryMetrics;
import org.elasticsearch.xpack.stateless.lucene.IndexBlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;
import org.elasticsearch.xpack.stateless.lucene.LocalFileCloseTracker;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/// Drives [RelocationDiagnostics] with real closes on a real [IndexDirectory]: closes before the pre-flush window are not counted,
/// closes between the windows are not counted, and each window reports its own count, total and max.
public class RelocationDiagnosticsTests extends ESTestCase {

    public void testWindowsOnlyCountTheirOwnCloses() throws Exception {
        final Path path = PathUtils.get(createTempDir().toString());
        final var cacheDirectory = new IndexBlobStoreCacheDirectory(mockedCacheService(), null);
        cacheDirectory.setBlobContainer(ignore -> mock(BlobContainer.class));
        try (
            IndexDirectory directory = new IndexDirectory(
                FSDirectory.open(path),
                cacheDirectory,
                null,
                true,
                new LocalFileCloseTracker(new RecordingMeterRegistry())
            )
        ) {
            final String filename = "_0.cfs";
            try (IndexOutput output = directory.createOutput(filename, IOContext.DEFAULT)) {
                output.writeBytes(randomByteArrayOfLength(64), 64);
            }
            final var diagnostics = new RelocationDiagnostics(directory.localFileCloseStats());

            openAndClose(directory, filename, between(1, 3)); // before any window: ignored

            diagnostics.startPreFlushWindow();
            final int preFlushCloses = between(1, 5);
            openAndClose(directory, filename, preFlushCloses);
            diagnostics.endPreFlushWindow(new Engine.FlushResult(false, 7L));

            openAndClose(directory, filename, between(1, 3)); // between the windows (prewarm, permits): ignored

            diagnostics.startFinalFlushWindow(123_456L);
            final int finalFlushCloses = between(1, 5);
            openAndClose(directory, filename, finalFlushCloses);
            // a merge or an upload closing inputs of the same shard meanwhile: counted for the shard, not for the flushing thread
            final int otherThreadCloses = between(1, 3);
            final var merger = new Thread(() -> {
                try {
                    openAndClose(directory, filename, otherThreadCloses);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
            merger.start();
            merger.join();
            diagnostics.endFinalFlushWindow(TimeValue.timeValueMillis(42));

            // the upload wait: the upload thread closes the files it uploaded
            final int uploadCloses = between(1, 4);
            final var uploader = new Thread(() -> {
                try {
                    openAndClose(directory, filename, uploadCloses);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
            uploader.start();
            uploader.join();
            diagnostics.endUploadWaitWindow(TimeValue.timeValueMillis(9));

            openAndClose(directory, filename, between(1, 3)); // after: ignored

            assertThat(diagnostics.preFlushCloses().count(), equalTo((long) preFlushCloses));
            assertThat(diagnostics.preFlushCloses().totalNanos(), greaterThan(0L));
            assertThat(diagnostics.preFlushCloses().onThreadCount(), equalTo(0L));
            assertThat(diagnostics.finalFlushCloses().count(), equalTo((long) finalFlushCloses + otherThreadCloses));
            assertThat(diagnostics.finalFlushCloses().totalNanos(), greaterThan(0L));
            assertThat(diagnostics.finalFlushCloses().onThreadCount(), equalTo((long) finalFlushCloses));
            assertThat(diagnostics.finalFlushCloses().onThreadNanos(), greaterThan(0L));
            assertThat(diagnostics.finalFlushCloses().onThreadNanos(), lessThan(diagnostics.finalFlushCloses().totalNanos()));
            assertThat(diagnostics.uploadWaitCloses().count(), equalTo((long) uploadCloses));
            assertThat(diagnostics.uploadWaitCloses().totalNanos(), greaterThan(0L));
            assertThat(diagnostics.uploadWaitCloses().onThreadCount(), equalTo(0L));
            assertThat(diagnostics.uploadWaitDuration(), equalTo(TimeValue.timeValueMillis(9)));
            assertThat(diagnostics.indexBufferBytesAtPermits(), equalTo(123_456L));
            assertThat(diagnostics.finalFlushOnlyDuration(), equalTo(TimeValue.timeValueMillis(42)));

            final Map<String, Object> fields = new HashMap<>();
            diagnostics.putLogFields(fields);
            assertThat(fields.get("elasticsearch.primary.relocation.pre_flush_skipped"), equalTo(false));
            assertThat(fields.get("elasticsearch.primary.relocation.pre_flush_generation"), equalTo(7L));
            assertThat(fields.get("elasticsearch.primary.relocation.pre_flush_local_file_closes"), equalTo((long) preFlushCloses));
            assertThat(
                fields.get("elasticsearch.primary.relocation.final_flush_local_file_closes"),
                equalTo((long) finalFlushCloses + otherThreadCloses)
            );
            assertThat(
                fields.get("elasticsearch.primary.relocation.final_flush_local_file_closes_on_thread"),
                equalTo((long) finalFlushCloses)
            );
            assertThat(fields.get("elasticsearch.primary.relocation.index_buffer_bytes_at_permits"), equalTo(123_456L));
            assertThat(fields.get("elasticsearch.primary.relocation.final_flush_only_duration"), equalTo(42L));
            assertThat(fields.get("elasticsearch.primary.relocation.final_flush_local_file_close_time"), equalTo(0L)); // sub-ms closes
            assertThat(fields.get("elasticsearch.primary.relocation.upload_wait_duration"), equalTo(9L));
            assertThat(fields.get("elasticsearch.primary.relocation.upload_wait_local_file_closes"), equalTo((long) uploadCloses));
        }
    }

    private static void openAndClose(IndexDirectory directory, String filename, int times) throws IOException {
        for (int i = 0; i < times; i++) {
            try (var input = directory.openInput(filename, randomFrom(IOContext.READONCE, IOContext.DEFAULT))) {
                input.readByte();
            }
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
