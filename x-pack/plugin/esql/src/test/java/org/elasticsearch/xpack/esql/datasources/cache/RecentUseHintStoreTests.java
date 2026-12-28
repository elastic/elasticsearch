/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.apache.logging.log4j.Level;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class RecentUseHintStoreTests extends ESTestCase {

    private static final Set<String> SECRET_SETTINGS = Set.of(
        "access_key",
        "secret_key",
        "session_token",
        "credentials",
        "access_token",
        "connection_string",
        "key",
        "sas_token"
    );

    public void testDebouncedAtomicFlushAndReloadRoundTrip() throws IOException {
        Path dir = createTempDir();
        Path warmingDir = dir.resolve(RecentUseHintStore.DIR_NAME);
        Files.createDirectories(warmingDir);
        Path staleTmp = warmingDir.resolve(RecentUseHintStore.TEMP_FILE_NAME);
        Files.writeString(staleTmp, "{\"stale\":true}", StandardCharsets.UTF_8);

        Path hintFile = warmingDir.resolve(RecentUseHintStore.FILE_NAME);
        AtomicLong clock = new AtomicLong(1_000L);
        List<Runnable> scheduledTasks = new ArrayList<>();
        AtomicInteger cancelCount = new AtomicInteger();

        RecentUseHintStore store = new RecentUseHintStore(
            hintFile,
            SECRET_SETTINGS,
            clock::get,
            TimeValue.timeValueSeconds(30),
            (task, delay) -> {
                assertEquals(TimeValue.timeValueSeconds(30), delay);
                scheduledTasks.add(task);
                return cancelCount::incrementAndGet;
            }
        );

        assertFalse("stale temp file must be removed on startup", Files.exists(staleTmp));
        assertTrue(store.entries().isEmpty());

        assertTrue(store.recordDataset("ds_alpha", "parquet"));
        clock.set(2_000L);
        assertTrue(store.recordDataset("ds_alpha", "parquet"));
        clock.set(3_000L);
        assertTrue(
            store.recordUri(
                "s3_main",
                "s3://my-bucket:443/logs/2026/data.parquet",
                Map.of("format", "parquet", "schema_resolution", "first_file_wins"),
                "parquet"
            )
        );

        assertEquals("debounced mutations must coalesce into one scheduled flush", 1, scheduledTasks.size());
        assertFalse("debounce must not flush synchronously on query path", Files.exists(hintFile));

        scheduledTasks.get(0).run();
        assertTrue(Files.exists(hintFile));
        assertFalse("atomic move must leave no temp file behind", Files.exists(staleTmp));

        RecentUseHintStore reloaded = new RecentUseHintStore(hintFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null);
        List<RecentUseHintStore.HintEntry> entries = reloaded.entries();
        assertEquals(2, entries.size());
        assertEquals(RecentUseHintStore.Kind.URI, entries.get(0).kind());
        assertEquals("s3_main", entries.get(0).dataSource());
        assertEquals("s3://my-bucket:443/logs/2026/data.parquet", entries.get(0).uri());
        assertEquals(Map.of("format", "parquet", "schema_resolution", "first_file_wins"), entries.get(0).config());
        assertEquals(3_000L, entries.get(0).lastUsedEpochMs());
        assertEquals(1L, entries.get(0).hitCount());

        assertEquals(RecentUseHintStore.Kind.DATASET, entries.get(1).kind());
        assertEquals("ds_alpha", entries.get(1).dataset());
        assertEquals(2_000L, entries.get(1).lastUsedEpochMs());
        assertEquals(2L, entries.get(1).hitCount());

        store.close();
        reloaded.close();
    }

    public void testLruEvictionAt64EntriesAnd16KiBSizeCap() throws IOException {
        Path hintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        AtomicLong clock = new AtomicLong(100L);

        try (
            RecentUseHintStore store = new RecentUseHintStore(hintFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
        ) {
            for (int i = 0; i < 80; i++) {
                clock.set(1_000L + i);
                assertTrue(store.recordDataset("ds_" + i, "parquet"));
            }
            List<RecentUseHintStore.HintEntry> inMemory = store.entries();
            assertEquals(RecentUseHintStore.MAX_ENTRIES, inMemory.size());
            assertEquals("ds_79", inMemory.get(0).dataset());
            assertEquals("ds_16", inMemory.get(RecentUseHintStore.MAX_ENTRIES - 1).dataset());
        }

        RecentUseHintStore reloaded = new RecentUseHintStore(hintFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null);
        assertEquals(RecentUseHintStore.MAX_ENTRIES, reloaded.entries().size());
        reloaded.close();

        Path sizedHintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        String longSegment = "a".repeat(320);
        try (
            RecentUseHintStore bigStore = new RecentUseHintStore(
                sizedHintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            for (int i = 0; i < RecentUseHintStore.MAX_ENTRIES; i++) {
                clock.set(10_000L + i);
                assertTrue(
                    bigStore.recordUri(
                        "s3_ds",
                        "s3://bucket-" + i + "/" + longSegment + "/part-" + i + ".parquet",
                        Map.of("format", "parquet"),
                        "parquet"
                    )
                );
            }
        }
        long persistedBytes = Files.size(sizedHintFile);
        assertThat(persistedBytes, lessThanOrEqualTo((long) RecentUseHintStore.MAX_SERIALIZED_BYTES));
        try (
            RecentUseHintStore bigReloaded = new RecentUseHintStore(
                sizedHintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            assertFalse(bigReloaded.entries().isEmpty());
            assertEquals("s3://bucket-63/" + longSegment + "/part-63.parquet", bigReloaded.entries().get(0).uri());
        }

        // Per-entry 1 KiB cap: oversized newest entry is refused and cannot wipe existing entries.
        Path cappedHintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        try (
            RecentUseHintStore cappedStore = new RecentUseHintStore(
                cappedHintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            for (int i = 0; i < 10; i++) {
                clock.set(20_000L + i);
                assertTrue(cappedStore.recordDataset("keep_" + i, "parquet"));
            }
            clock.set(25_000L);
            assertFalse(
                cappedStore.recordUri(
                    "s3_ds",
                    "s3://bucket/" + "x".repeat(RecentUseHintStore.MAX_ENTRY_BYTES) + ".parquet",
                    Map.of("format", "parquet"),
                    "parquet"
                )
            );
            assertFalse(
                cappedStore.recordUri(
                    "s3_ds",
                    "s3://bucket/ok.parquet",
                    Map.of("large_option", "y".repeat(RecentUseHintStore.MAX_ENTRY_BYTES)),
                    "parquet"
                )
            );
            assertFalse(cappedStore.recordDataset("ds_" + "z".repeat(RecentUseHintStore.MAX_ENTRY_BYTES), "parquet"));
            assertEquals(10, cappedStore.entries().size());
        }
        try (
            RecentUseHintStore cappedReloaded = new RecentUseHintStore(
                cappedHintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            assertEquals(10, cappedReloaded.entries().size());
            assertEquals("keep_9", cappedReloaded.entries().get(0).dataset());
        }
    }

    public void testFinalEntryCapAndStructuredHintKey() throws IOException {
        AtomicLong clock = new AtomicLong(1_000L);

        // 1. Final-entry 1 KiB check in upsertLocked: an update that pushes size over 1024 (formatHint or hitCount 9->10) is rejected
        // and leaves the existing entry intact.
        Path capFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        String exactDsPrefix = "{\"kind\":\"dataset\",\"dataset\":\"";
        String exactDsSuffix = "\",\"lastUsedEpochMs\":1000,\"hitCount\":9}";
        int dsNameLen = RecentUseHintStore.MAX_ENTRY_BYTES - exactDsPrefix.length() - exactDsSuffix.length();
        String exactDs = "d".repeat(dsNameLen);
        Files.createDirectories(capFile.getParent());
        Files.writeString(capFile, "{\"version\":1,\"entries\":[" + exactDsPrefix + exactDs + exactDsSuffix + "]}", StandardCharsets.UTF_8);

        try (
            RecentUseHintStore store = new RecentUseHintStore(capFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
        ) {
            assertEquals(1, store.entries().size());
            assertEquals(9L, store.entries().get(0).hitCount());
            clock.set(2_000L);
            // 10th hit expands hitCount from 1 digit to 2 digits (1025 > 1024) -> refused, keeping hitCount=9 intact.
            assertFalse(store.recordDataset(exactDs, null));
            assertEquals(9L, store.entries().get(0).hitCount());
            assertEquals(1_000L, store.entries().get(0).lastUsedEpochMs());

            // Also verify formatHint addition pushing an admitted entry past 1024 bytes is refused.
            String nearCapDs = "e".repeat(dsNameLen - 10);
            assertTrue(store.recordDataset(nearCapDs, null));
            clock.set(3_000L);
            assertFalse(store.recordDataset(nearCapDs, "parquet"));
            RecentUseHintStore.HintEntry kept = store.entries().get(0);
            assertEquals(nearCapDs, kept.dataset());
            assertEquals(1L, kept.hitCount());
            assertNull(kept.formatHint());
        }

        // 2. Structured HintKey prevents Map.toString() collisions ({a="b, c=d"} vs {a="b", c="d"}).
        Path keyFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        try (
            RecentUseHintStore store = new RecentUseHintStore(keyFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
        ) {
            clock.set(4_000L);
            assertTrue(store.recordUri("s3_ds", "s3://bucket/a.parquet", Map.of("a", "b, c=d"), "parquet"));
            clock.set(5_000L);
            assertTrue(store.recordUri("s3_ds", "s3://bucket/a.parquet", Map.of("a", "b", "c", "d"), "parquet"));
            assertEquals(2, store.entries().size());
        }
        try (
            RecentUseHintStore reloaded = new RecentUseHintStore(keyFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
        ) {
            assertEquals(2, reloaded.entries().size());
            assertEquals(Map.of("a", "b", "c", "d"), reloaded.entries().get(0).config());
            assertEquals(Map.of("a", "b, c=d"), reloaded.entries().get(1).config());
        }
    }

    public void testSingleFlightSerializationBetweenScheduledFlushAndClose() throws Exception {
        Path hintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        AtomicLong clock = new AtomicLong(1_000L);
        List<Runnable> scheduled = new ArrayList<>();
        List<TimeValue> scheduledDelays = new ArrayList<>();
        AtomicInteger cancelled = new AtomicInteger();
        AtomicInteger writeCount = new AtomicInteger();
        CountDownLatch inFirstWrite = new CountDownLatch(1);
        CountDownLatch releaseFirstWrite = new CountDownLatch(1);
        CountDownLatch inSecondWrite = new CountDownLatch(1);
        CountDownLatch releaseSecondWrite = new CountDownLatch(1);

        RecentUseHintStore store = new RecentUseHintStore(
            hintFile,
            SECRET_SETTINGS,
            clock::get,
            TimeValue.timeValueSeconds(30),
            (task, delay) -> {
                synchronized (scheduled) {
                    scheduled.add(task);
                    scheduledDelays.add(delay);
                }
                return cancelled::incrementAndGet;
            },
            () -> {
                int idx = writeCount.incrementAndGet();
                try {
                    if (idx == 1) {
                        inFirstWrite.countDown();
                        assertTrue(releaseFirstWrite.await(10, TimeUnit.SECONDS));
                    } else if (idx == 2) {
                        inSecondWrite.countDown();
                        assertTrue(releaseSecondWrite.await(10, TimeUnit.SECONDS));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
        );

        // 1. Slow write #1 parked after snapshot capture: multiple updates must queue ZERO extra callbacks while active,
        // then completion schedules ONE delayed 30s follow-up.
        assertTrue(store.recordDataset("initial_ds", "parquet"));
        assertEquals(1, scheduled.size());

        List<Throwable> errors = new ArrayList<>();
        CountDownLatch flush1Done = new CountDownLatch(1);
        Thread flush1Thread = new Thread(() -> {
            try {
                scheduled.get(0).run();
            } catch (Throwable t) {
                synchronized (errors) {
                    errors.add(t);
                }
            } finally {
                flush1Done.countDown();
            }
        });
        try {
            flush1Thread.start();
            assertTrue("first write must reach beforeWriteHook after snapshot capture", inFirstWrite.await(5, TimeUnit.SECONDS));

            clock.set(2_000L);
            assertTrue(store.recordDataset("mid_write_1a", "orc"));
            clock.set(2_100L);
            assertTrue(store.recordDataset("mid_write_1b", "parquet"));
            clock.set(2_200L);
            assertTrue(store.recordDataset("mid_write_1a", "orc"));
            synchronized (scheduled) {
                assertEquals("no extra callbacks may be scheduled while active write is in progress", 1, scheduled.size());
            }
        } finally {
            releaseFirstWrite.countDown();
        }
        assertTrue(flush1Done.await(5, TimeUnit.SECONDS));
        assertTrue("unexpected thread errors: " + errors, errors.isEmpty());
        assertEquals("scheduled callback must write exactly one snapshot", 1, writeCount.get());
        synchronized (scheduled) {
            assertEquals("completion of slow write must schedule one delayed follow-up", 2, scheduled.size());
            assertEquals(TimeValue.timeValueSeconds(30), scheduledDelays.get(1));
        }

        // 2. Write #2 gated after snapshot capture, update recorded mid-write, then close() serializes and flushes it.
        CountDownLatch flush2Done = new CountDownLatch(1);
        Thread flush2Thread = new Thread(() -> {
            try {
                scheduled.get(1).run();
            } catch (Throwable t) {
                synchronized (errors) {
                    errors.add(t);
                }
            } finally {
                flush2Done.countDown();
            }
        });
        CountDownLatch closeDone = new CountDownLatch(1);
        Thread closeThread = new Thread(() -> {
            try {
                store.close();
            } catch (Throwable t) {
                synchronized (errors) {
                    errors.add(t);
                }
            } finally {
                closeDone.countDown();
            }
        });
        try {
            flush2Thread.start();
            assertTrue("second write must reach beforeWriteHook after snapshot capture", inSecondWrite.await(5, TimeUnit.SECONDS));

            clock.set(3_000L);
            assertTrue(store.recordDataset("mid_write_2", "parquet"));
            synchronized (scheduled) {
                assertEquals("no extra callback while write 2 is active", 2, scheduled.size());
            }
            closeThread.start();
            // Wait until close() has set closed=true and is blocked on flushLock before releasing write #2.
            assertBusy(() -> assertEquals(Thread.State.BLOCKED, closeThread.getState()), 5, TimeUnit.SECONDS);
        } finally {
            releaseSecondWrite.countDown();
        }
        assertTrue(flush2Done.await(5, TimeUnit.SECONDS));
        assertTrue(closeDone.await(5, TimeUnit.SECONDS));
        assertTrue("unexpected thread errors: " + errors, errors.isEmpty());
        assertEquals("close() must perform the third write for mid_write_2", 3, writeCount.get());
        assertEquals("no follow-up timer may be cancelled once write 2 sees closed=true", 0, cancelled.get());

        // Also test close() cancelling a pending (not yet running) follow-up timer via timed latch (zero spin).
        Path cancelHintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        CountDownLatch pendingCancelled = new CountDownLatch(1);
        RecentUseHintStore cancelStore = new RecentUseHintStore(
            cancelHintFile,
            SECRET_SETTINGS,
            clock::get,
            TimeValue.timeValueSeconds(30),
            (task, delay) -> pendingCancelled::countDown
        );
        assertTrue(cancelStore.recordDataset("pending_ds", "parquet"));
        cancelStore.close();
        assertTrue("close() must cancel pending scheduled flush", pendingCancelled.await(5, TimeUnit.SECONDS));

        List<RecentUseHintStore.HintEntry> expectedInMemory = store.entries();
        assertEquals(4, expectedInMemory.size());
        try (
            RecentUseHintStore reloaded = new RecentUseHintStore(
                hintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            assertEquals("disk state after close() must match in-memory snapshot", expectedInMemory, reloaded.entries());
        }
    }

    public void testHardZeroSecretRejection() throws IOException {
        Path hintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        AtomicLong clock = new AtomicLong(5_000L);

        try (
            RecentUseHintStore store = new RecentUseHintStore(hintFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
        ) {
            assertFalse(
                store.recordUri(
                    null,
                    "https://bucket.s3.amazonaws.com/data.parquet?X-Amz-Algorithm=AWS4-HMAC-SHA256"
                        + "&X-Amz-Credential=AKIASECRETCRED&X-Amz-Security-Token=SECTOKEN123&X-Amz-Signature=SIGSECRET999",
                    Map.of(),
                    "parquet"
                )
            );
            assertFalse(
                store.recordUri(
                    null,
                    "https://acct.blob.core.windows.net/container/file.parquet?sv=2023-01-03&sig=AZURESASSECRET",
                    Map.of(),
                    "parquet"
                )
            );
            assertFalse(store.recordUri(null, "s3://bucket/file.parquet#token=FRAGSECRET", Map.of(), "parquet"));
            assertFalse(store.recordUri(null, "s3://myuser:MYPASSSECRET@bucket/file.parquet", Map.of(), "parquet"));
            assertFalse(store.recordUri(null, "https://user%40corp:ENC_PASS@host/file.parquet", Map.of(), "parquet"));
            assertFalse(store.recordUri(null, "s3://bucket/file.parquet%3FX-Amz-Signature=ENC_SIG", Map.of(), "parquet"));
            assertFalse(store.recordUri(null, "s3://bucket/file.parquet%23ENC_FRAG", Map.of(), "parquet"));
            assertFalse(store.recordUri(null, "s3://bucket/a.parquet,s3://user:SENTINEL@bucket/b.parquet", Map.of(), "parquet"));

            assertFalse(store.recordUri("s3_ds", "s3://bucket/a.parquet", Map.of("secret_key", "INLINE_S3_SECRET"), "parquet"));
            assertFalse(store.recordUri("s3_ds", "s3://bucket/a.parquet", Map.of("SECRET_KEY", "UPPER_SECRET"), "parquet"));
            assertFalse(store.recordUri("s3_ds", "s3://bucket/a.parquet", Map.of("s3.access_key", "DOTTED_SECRET"), "parquet"));
            assertFalse(store.recordUri("s3_ds", "s3://bucket/a.parquet", Map.of("session_token_value", "PREFIX_SECRET"), "parquet"));
            assertFalse(
                store.recordUri(
                    "gcs_ds",
                    "gs://bucket/a.parquet",
                    Map.of("nested", Map.of("credentials", "NESTED_CREDS_SECRET")),
                    "parquet"
                )
            );
            assertFalse(store.recordUri("gcs_ds", "gs://bucket/a.parquet", Map.of("list_setting", List.of("LIST_SECRET")), "parquet"));
            assertFalse(
                store.recordUri(
                    "az_ds",
                    "https://acct.blob.core.windows.net/c/a.parquet",
                    Map.of("token_holder", new SecureString("SECURE_STRING_VAL".toCharArray())),
                    "parquet"
                )
            );
            assertFalse(store.recordUri("s3_ds", "s3://bucket/a.parquet", Map.of("endpoint", "https://u:ENDPOINT_PASS@host"), "parquet"));
            assertFalse(
                store.recordUri(
                    "az_ds",
                    "https://acct.blob.core.windows.net/c/a.parquet",
                    Map.of("endpoint", "https://h/?sig=ENDPOINT_SAS"),
                    "parquet"
                )
            );
            assertFalse(store.recordUri("s3_ds", "s3://bucket/a.parquet", Map.of("endpoint", "u:RAW_COLON_AT_PASS@host"), "parquet"));
            assertFalse(
                store.recordUri(
                    "az_ds",
                    "https://acct.blob.core.windows.net/c/a.parquet",
                    Map.of("endpoint", "//host/path?sig=REL_PROTO_SENTINEL"),
                    "parquet"
                )
            );
            assertFalse(
                store.recordUri(
                    "az_ds",
                    "https://acct.blob.core.windows.net/c/a.parquet",
                    Map.of("endpoint", "?sig=REL_QUERY_SENTINEL"),
                    "parquet"
                )
            );
            assertFalse(
                store.recordUri(
                    "az_ds",
                    "https://acct.blob.core.windows.net/c/a.parquet",
                    Map.of("endpoint", "//host/bare-path"),
                    "parquet"
                )
            );
            assertFalse(
                store.recordUri(
                    "az_ds",
                    "https://acct.blob.core.windows.net/c/a.parquet",
                    Map.of("endpoint", "path#REL_FRAG_SENTINEL"),
                    "parquet"
                )
            );
            assertFalse(
                store.recordUri(
                    "az_ds",
                    "https://acct.blob.core.windows.net/c/a.parquet",
                    Map.of("endpoint", "path%3Fsig=REL_ENC_SENTINEL"),
                    "parquet"
                )
            );

            // Safe URI with '@' in path (not authority) and non-secret flat config including safe URL endpoint must succeed.
            assertTrue(
                store.recordUri(
                    "s3_ds",
                    "s3://safe-bucket/folder/file@2x.parquet",
                    Map.of("format", "parquet", "key_column", "id", "endpoint", "https://minio.internal:9000"),
                    "parquet"
                )
            );
            assertEquals(1, store.entries().size());
        }

        String raw = Files.readString(hintFile, StandardCharsets.UTF_8);
        for (String secret : List.of(
            "AKIASECRETCRED",
            "SECTOKEN123",
            "SIGSECRET999",
            "AZURESASSECRET",
            "FRAGSECRET",
            "MYPASSSECRET",
            "ENC_PASS",
            "ENC_SIG",
            "ENC_FRAG",
            "SENTINEL",
            "INLINE_S3_SECRET",
            "UPPER_SECRET",
            "DOTTED_SECRET",
            "PREFIX_SECRET",
            "NESTED_CREDS_SECRET",
            "LIST_SECRET",
            "SECURE_STRING_VAL",
            "ENDPOINT_PASS",
            "ENDPOINT_SAS",
            "RAW_COLON_AT_PASS",
            "REL_PROTO_SENTINEL",
            "REL_QUERY_SENTINEL",
            "REL_FRAG_SENTINEL",
            "REL_ENC_SENTINEL"
        )) {
            assertThat("secret substring must never reach disk", raw, not(containsString(secret)));
        }
        assertThat(raw, containsString("s3://safe-bucket/folder/file@2x.parquet"));
        assertThat(raw, containsString("https://minio.internal:9000"));
    }

    public void testFaultToleranceLogsWarnAndReturnsEmpty() throws IOException {
        AtomicLong clock = new AtomicLong(1_000L);

        // 1. Missing file starts cleanly with empty hints and no WARN.
        Path missing = createTempDir().resolve("missing.json");
        try (MockLog mockLog = MockLog.capture(RecentUseHintStore.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no warn on missing", RecentUseHintStore.class.getCanonicalName(), Level.WARN, "*")
            );
            try (
                RecentUseHintStore s = new RecentUseHintStore(missing, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
            ) {
                assertTrue(s.entries().isEmpty());
            }
            mockLog.assertAllExpectationsMatched();
        }

        // 2. Empty, truncated, malformed (without echoing tokens), unsupported version, oversized -> WARN and empty hints.
        for (String badContent : List.of(
            "",
            "{\"version\":1,\"entries\":[{\"kind\":\"dataset\"",
            "{\"bad\":SECRET_LEAK_TOKEN",
            "{\"version\":99,\"entries\":[]}",
            "x".repeat(RecentUseHintStore.MAX_SERIALIZED_BYTES + 128)
        )) {
            Path badFile = createTempDir().resolve(RecentUseHintStore.FILE_NAME);
            Files.writeString(badFile, badContent, StandardCharsets.UTF_8);
            try (MockLog mockLog = MockLog.capture(RecentUseHintStore.class)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation("fault warn", RecentUseHintStore.class.getCanonicalName(), Level.WARN, "*")
                );
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation(
                        "no raw content echo",
                        RecentUseHintStore.class.getCanonicalName(),
                        Level.WARN,
                        "*SECRET_LEAK_TOKEN*"
                    )
                );
                try (
                    RecentUseHintStore s = new RecentUseHintStore(
                        badFile,
                        SECRET_SETTINGS,
                        clock::get,
                        TimeValue.timeValueSeconds(30),
                        null
                    )
                ) {
                    assertTrue(s.entries().isEmpty());
                }
                mockLog.assertAllExpectationsMatched();
            }
        }

        // 3. Read-only target directory logs one WARN across consecutive failures, and resets after recovery.
        if (createTempDir().getFileSystem().supportedFileAttributeViews().contains("posix")) {
            Path roDir = createTempDir().resolve("ro-warming");
            Files.createDirectories(roDir);
            Path roFile = roDir.resolve(RecentUseHintStore.FILE_NAME);
            Files.setPosixFilePermissions(roDir, PosixFilePermissions.fromString("r-xr-xr-x"));
            try {
                if (Files.isWritable(roDir) == false) {
                    RecentUseHintStore roStore = new RecentUseHintStore(
                        roFile,
                        SECRET_SETTINGS,
                        clock::get,
                        TimeValue.timeValueSeconds(30),
                        null
                    );
                    try (MockLog mockLog = MockLog.capture(RecentUseHintStore.class)) {
                        mockLog.addExpectation(
                            new MockLog.SeenEventExpectation(
                                "first write warn",
                                RecentUseHintStore.class.getCanonicalName(),
                                Level.WARN,
                                "*"
                            )
                        );
                        assertTrue(roStore.recordDataset("ds_ro_1", "parquet"));
                        roStore.flushAsync();
                        mockLog.assertAllExpectationsMatched();
                    }
                    try (MockLog mockLog = MockLog.capture(RecentUseHintStore.class)) {
                        mockLog.addExpectation(
                            new MockLog.UnseenEventExpectation(
                                "second failure no warn",
                                RecentUseHintStore.class.getCanonicalName(),
                                Level.WARN,
                                "*"
                            )
                        );
                        assertTrue(roStore.recordDataset("ds_ro_2", "parquet"));
                        roStore.flushAsync();
                        mockLog.assertAllExpectationsMatched();
                    }
                    // Recover permissions -> successful write resets warnedWrite; subsequent failure warns once again.
                    Files.setPosixFilePermissions(roDir, PosixFilePermissions.fromString("rwx------"));
                    assertTrue(roStore.recordDataset("ds_ro_3", "parquet"));
                    roStore.flushAsync();
                    Files.setPosixFilePermissions(roDir, PosixFilePermissions.fromString("r-xr-xr-x"));
                    try (MockLog mockLog = MockLog.capture(RecentUseHintStore.class)) {
                        mockLog.addExpectation(
                            new MockLog.SeenEventExpectation(
                                "post-recovery warn",
                                RecentUseHintStore.class.getCanonicalName(),
                                Level.WARN,
                                "*"
                            )
                        );
                        assertTrue(roStore.recordDataset("ds_ro_4", "parquet"));
                        roStore.close();
                        mockLog.assertAllExpectationsMatched();
                    }
                }
            } finally {
                Files.setPosixFilePermissions(roDir, PosixFilePermissions.fromString("rwx------"));
            }
        }

        // 4. Target path being a directory logs WARN on load and once across repeated flush failures on all filesystems.
        Path dirAsFile = createTempDir().resolve(RecentUseHintStore.FILE_NAME);
        Files.createDirectories(dirAsFile);
        final RecentUseHintStore dirStore;
        try (MockLog mockLog = MockLog.capture(RecentUseHintStore.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation("non-regular load warn", RecentUseHintStore.class.getCanonicalName(), Level.WARN, "*")
            );
            dirStore = new RecentUseHintStore(dirAsFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null);
            assertTrue(dirStore.entries().isEmpty());
            mockLog.assertAllExpectationsMatched();
        }
        try (MockLog mockLog = MockLog.capture(RecentUseHintStore.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation("first flush fail warn", RecentUseHintStore.class.getCanonicalName(), Level.WARN, "*")
            );
            assertTrue(dirStore.recordDataset("ds_dir_1", "parquet"));
            dirStore.flushAsync();
            mockLog.assertAllExpectationsMatched();
        }
        try (MockLog mockLog = MockLog.capture(RecentUseHintStore.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "second flush fail no warn",
                    RecentUseHintStore.class.getCanonicalName(),
                    Level.WARN,
                    "*"
                )
            );
            assertTrue(dirStore.recordDataset("ds_dir_2", "parquet"));
            dirStore.close();
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testSaturatingHitCountAndFutureTimestampClampOnReload() throws IOException {
        Path hintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        Files.createDirectories(hintFile.getParent());
        Files.writeString(
            hintFile,
            "{\"version\":1,\"entries\":[{\"kind\":\"dataset\",\"dataset\":\"max_ds\",\"lastUsedEpochMs\":999999999,\"hitCount\":"
                + Long.MAX_VALUE
                + ",\"formatHint\":\"parquet\"}]}",
            StandardCharsets.UTF_8
        );

        AtomicLong clock = new AtomicLong(1_000L);
        try (
            RecentUseHintStore store = new RecentUseHintStore(hintFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
        ) {
            List<RecentUseHintStore.HintEntry> loaded = store.entries();
            assertEquals(1, loaded.size());
            assertEquals("future timestamp must clamp to now on load", 1_000L, loaded.get(0).lastUsedEpochMs());
            assertEquals(Long.MAX_VALUE, loaded.get(0).hitCount());

            clock.set(2_000L);
            assertTrue(store.recordDataset("max_ds", "parquet"));
            List<RecentUseHintStore.HintEntry> updated = store.entries();
            assertEquals(1, updated.size());
            assertEquals(2_000L, updated.get(0).lastUsedEpochMs());
            assertEquals("hitCount must saturate at Long.MAX_VALUE", Long.MAX_VALUE, updated.get(0).hitCount());
        }
    }

    public void testPruneDatasetsAndNullNodeEnvironmentFallback() throws IOException {
        Path hintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        AtomicLong clock = new AtomicLong(1_000L);

        try (
            RecentUseHintStore store = new RecentUseHintStore(hintFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
        ) {
            assertTrue(store.recordDataset("keep_ds", "parquet"));
            clock.set(2_000L);
            assertTrue(store.recordDataset("deleted_ds", "parquet"));
            clock.set(3_000L);
            assertTrue(store.recordDataset("closed_ds", "orc"));
            assertEquals(2, store.pruneDatasets(Set.of("deleted_ds", "closed_ds")));
        }

        try (
            RecentUseHintStore reloaded = new RecentUseHintStore(
                hintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            assertEquals(1, reloaded.entries().size());
            assertThat(reloaded.entries().get(0).dataset(), equalTo("keep_ds"));
        }

        // Null NodeEnvironment: persistence disabled cleanly, in-memory MRU still works.
        try (RecentUseHintStore memOnly = new RecentUseHintStore((NodeEnvironment) null, null, SECRET_SETTINGS)) {
            assertFalse(memOnly.isPersistenceEnabled());
            assertTrue(memOnly.recordDataset("mem_ds", "parquet"));
            assertFalse(memOnly.recordUri("s3_ds", "s3://bucket/a.parquet", Map.of("secret_key", "bad"), "parquet"));
            assertEquals(1, memOnly.entries().size());
            assertEquals("mem_ds", memOnly.entries().get(0).dataset());
        }
    }

    public void testTransientFlushFailurePreservesDirtyAndRecoversOnClose() throws IOException {
        AtomicLong clock = new AtomicLong(1_000L);

        // 1. Block hintFile with a directory -> flushAsync fails -> remove blocker -> close() must still flush.
        Path hintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        Files.createDirectories(hintFile);
        RecentUseHintStore store = new RecentUseHintStore(hintFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null);
        assertTrue(store.recordDataset("ds_transient", "parquet"));
        store.flushAsync();
        assertTrue("blocking directory must still exist after failed write", Files.isDirectory(hintFile));

        IOUtils.rm(hintFile);
        store.close();

        try (
            RecentUseHintStore reloaded = new RecentUseHintStore(
                hintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            assertEquals(1, reloaded.entries().size());
            assertEquals("ds_transient", reloaded.entries().get(0).dataset());
            assertEquals(1L, reloaded.entries().get(0).hitCount());
        }

        // 2. Scheduled flush failure preserves dirty=true and schedules a debounced retry.
        Path retryFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        Files.createDirectories(retryFile);
        List<Runnable> scheduled = new ArrayList<>();
        RecentUseHintStore retryStore = new RecentUseHintStore(
            retryFile,
            SECRET_SETTINGS,
            clock::get,
            TimeValue.timeValueSeconds(30),
            (task, delay) -> {
                scheduled.add(task);
                return () -> {};
            }
        );
        assertTrue(retryStore.recordDataset("ds_retry", "orc"));
        assertEquals(1, scheduled.size());
        scheduled.get(0).run();
        assertEquals("failed flush must keep dirty=true and schedule one retry", 2, scheduled.size());
        IOUtils.rm(retryFile);
        scheduled.get(1).run();
        assertTrue("scheduled retry must persist file before close()", Files.isRegularFile(retryFile));
        assertThat(Files.readString(retryFile, StandardCharsets.UTF_8), containsString("\"ds_retry\""));
        try (
            RecentUseHintStore reloadedBeforeClose = new RecentUseHintStore(
                retryFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            assertEquals(1, reloadedBeforeClose.entries().size());
            assertEquals("ds_retry", reloadedBeforeClose.entries().get(0).dataset());
        }
        retryStore.close();

        try (
            RecentUseHintStore reloaded = new RecentUseHintStore(
                retryFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            assertEquals(1, reloaded.entries().size());
            assertEquals("ds_retry", reloaded.entries().get(0).dataset());
        }

        // 3. POSIX read-only directory failure -> restore permissions -> close() persists without new writes.
        if (createTempDir().getFileSystem().supportedFileAttributeViews().contains("posix")) {
            Path roDir = createTempDir().resolve("ro-recover");
            Files.createDirectories(roDir);
            Path roFile = roDir.resolve(RecentUseHintStore.FILE_NAME);
            Files.setPosixFilePermissions(roDir, PosixFilePermissions.fromString("r-xr-xr-x"));
            try {
                if (Files.isWritable(roDir) == false) {
                    RecentUseHintStore roStore = new RecentUseHintStore(
                        roFile,
                        SECRET_SETTINGS,
                        clock::get,
                        TimeValue.timeValueSeconds(30),
                        null
                    );
                    assertTrue(roStore.recordDataset("ds_posix_recover", "parquet"));
                    roStore.flushAsync();
                    assertFalse(Files.exists(roFile));

                    Files.setPosixFilePermissions(roDir, PosixFilePermissions.fromString("rwx------"));
                    roStore.close();

                    try (
                        RecentUseHintStore reloaded = new RecentUseHintStore(
                            roFile,
                            SECRET_SETTINGS,
                            clock::get,
                            TimeValue.timeValueSeconds(30),
                            null
                        )
                    ) {
                        assertEquals(1, reloaded.entries().size());
                        assertEquals("ds_posix_recover", reloaded.entries().get(0).dataset());
                    }
                }
            } finally {
                Files.setPosixFilePermissions(roDir, PosixFilePermissions.fromString("rwx------"));
            }
        }
    }

    public void testGlobCharactersAllowedInAdHocUriPathsWhileSecretsRejected() throws IOException {
        Path hintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        AtomicLong clock = new AtomicLong(1_000L);

        List<String> validGlobs = List.of(
            "s3://bucket/logs/*.{parquet,csv}",
            "s3://bucket/2024-0[1-3]/*",
            "s3://bucket/logs/*.{parquet,csv},s3://bucket/2024-0[1-3]/*.parquet",
            "https://[::1]:9000/logs/*.{parquet,csv}",
            "file:///tmp/logs/2024-0[1-3]/*.{parquet,csv}"
        );

        try (
            RecentUseHintStore store = new RecentUseHintStore(hintFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
        ) {
            for (String uri : validGlobs) {
                clock.incrementAndGet();
                assertTrue("valid glob URI must be accepted: " + uri, store.recordUri(null, uri, Map.of(), null));
            }

            // Reject query, fragment, userinfo, control chars, authority globs, and secret WITH options on glob URIs.
            assertFalse(store.recordUri(null, "s3://bucket/logs/*.{parquet,csv}?sig=SECRET", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bucket/2024-0[1-3]/*#FRAG", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bucket/logs/*.{parquet,csv}%3Fsig=SECRET", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bucket/2024-0[1-3]/*%23FRAG", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://user:PASS@bucket/logs/*.{parquet,csv}", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://user%40corp:PASS@bucket/2024-0[1-3]/*", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bad{bucket}/logs/*.parquet", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bad[bucket]/logs/*.parquet", Map.of(), null));
            assertFalse(store.recordUri(null, "\ns3://bucket/logs/*.{parquet,csv}", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bucket/logs/*.{parquet,csv}\n", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bucket/logs/*.{parquet,csv}\r,s3://bucket/2024-0[1-3]/*.parquet", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bucket/logs/*.{parquet,csv},\ts3://bucket/2024-0[1-3]/*.parquet", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bucket/logs/a\nb/*.{parquet,csv}", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bucket/logs/a\u0000b/*.{parquet,csv}", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bucket/logs/a b/*.{parquet,csv}", Map.of(), null));
            assertFalse(store.recordUri(null, "s3://bucket/logs/*.{parquet,csv}\u007f", Map.of(), null));
            assertFalse(store.recordUri(null, "logs/*.{parquet,csv}", Map.of(), null));
            assertFalse(store.recordUri(null, "/logs/2024-0[1-3]/*.parquet", Map.of(), null));
            assertFalse(store.recordUri(null, "*.{parquet,csv}", Map.of(), null));
            assertFalse(store.recordUri("s3_ds", "s3://bucket/logs/*.{parquet,csv}", Map.of("secret_key", "INLINE_SECRET"), "parquet"));
        }

        try (
            RecentUseHintStore reloaded = new RecentUseHintStore(
                hintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            List<String> reloadedUris = reloaded.entries().stream().map(RecentUseHintStore.HintEntry::uri).toList();
            assertEquals(validGlobs.size(), reloadedUris.size());
            assertTrue(reloadedUris.containsAll(validGlobs));
        }
    }

    public void testIntegralNumericOptionsNormalizeToLongAcrossRestart() throws IOException {
        Path hintFile = createTempDir().resolve(RecentUseHintStore.DIR_NAME).resolve(RecentUseHintStore.FILE_NAME);
        AtomicLong clock = new AtomicLong(1_000L);

        try (
            RecentUseHintStore store = new RecentUseHintStore(hintFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
        ) {
            assertTrue(
                store.recordUri(
                    "s3_ds",
                    "s3://bucket/logs/*.parquet",
                    Map.of(
                        "max_rows",
                        100L,
                        "small_byte",
                        (byte) 7,
                        "small_short",
                        (short) 42,
                        "small_int",
                        99,
                        "ratio",
                        0.5d,
                        "flag",
                        true
                    ),
                    "parquet"
                )
            );
            assertEquals(100L, store.entries().get(0).config().get("max_rows"));
            assertEquals(7L, store.entries().get(0).config().get("small_byte"));
            assertEquals(42L, store.entries().get(0).config().get("small_short"));
            assertEquals(99L, store.entries().get(0).config().get("small_int"));
        }

        // After restart, JSON parses small numbers as Integer; normalization to Long must match live Long options.
        try (
            RecentUseHintStore reloaded = new RecentUseHintStore(
                hintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            assertEquals(1, reloaded.entries().size());
            assertEquals(1L, reloaded.entries().get(0).hitCount());
            assertEquals(100L, reloaded.entries().get(0).config().get("max_rows"));
            assertEquals(7L, reloaded.entries().get(0).config().get("small_byte"));
            assertEquals(42L, reloaded.entries().get(0).config().get("small_short"));
            assertEquals(99L, reloaded.entries().get(0).config().get("small_int"));

            clock.set(2_000L);
            assertTrue(
                reloaded.recordUri(
                    "s3_ds",
                    "s3://bucket/logs/*.parquet",
                    Map.of("max_rows", 100L, "small_byte", 7L, "small_short", 42L, "small_int", 99L, "ratio", 0.5d, "flag", true),
                    "parquet"
                )
            );
            assertEquals(1, reloaded.entries().size());
            assertEquals(2L, reloaded.entries().get(0).hitCount());

            clock.set(3_000L);
            assertTrue(
                reloaded.recordUri(
                    "s3_ds",
                    "s3://bucket/logs/*.parquet",
                    Map.of(
                        "max_rows",
                        100,
                        "small_byte",
                        (byte) 7,
                        "small_short",
                        (short) 42,
                        "small_int",
                        99,
                        "ratio",
                        0.5d,
                        "flag",
                        true
                    ),
                    "parquet"
                )
            );
            assertEquals(1, reloaded.entries().size());
            assertEquals(3L, reloaded.entries().get(0).hitCount());
        }

        try (
            RecentUseHintStore afterSecondRestart = new RecentUseHintStore(
                hintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            assertEquals(1, afterSecondRestart.entries().size());
            assertEquals(3L, afterSecondRestart.entries().get(0).hitCount());
            assertEquals(3_000L, afterSecondRestart.entries().get(0).lastUsedEpochMs());
        }
    }

    public void testFloatNumericOptionsRoundTripAndRejectNonFiniteOrUnsupported() throws Exception {
        Path hintFile = createTempDir().resolve("float_hints.json");
        AtomicLong clock = new AtomicLong(1_000L);
        double expected = Float.valueOf(1.1f).doubleValue();

        try (
            RecentUseHintStore store = new RecentUseHintStore(hintFile, SECRET_SETTINGS, clock::get, TimeValue.timeValueSeconds(30), null)
        ) {
            assertFalse(store.recordUri("s3_ds", "s3://bucket/logs/*.parquet", Map.of("ratio", Float.NaN), "parquet"));
            assertFalse(store.recordUri("s3_ds", "s3://bucket/logs/*.parquet", Map.of("ratio", Float.POSITIVE_INFINITY), "parquet"));
            assertFalse(store.recordUri("s3_ds", "s3://bucket/logs/*.parquet", Map.of("ratio", Double.NEGATIVE_INFINITY), "parquet"));
            assertFalse(store.recordUri("s3_ds", "s3://bucket/logs/*.parquet", Map.of("ratio", new BigDecimal("1.1")), "parquet"));
            assertFalse(store.recordUri("s3_ds", "s3://bucket/logs/*.parquet", Map.of("ratio", BigInteger.valueOf(42)), "parquet"));
            assertTrue(store.entries().isEmpty());

            assertTrue(store.recordUri("s3_ds", "s3://bucket/logs/*.parquet", Map.of("ratio", 1.1f, "zero", -0.0f), "parquet"));
            assertEquals(expected, store.entries().get(0).config().get("ratio"));
            assertEquals(0.0d, store.entries().get(0).config().get("zero"));
        }

        // After restart, JSON reads floating-point numbers back as Double; recording the same Float hits the same key.
        try (
            RecentUseHintStore reloaded = new RecentUseHintStore(
                hintFile,
                SECRET_SETTINGS,
                clock::get,
                TimeValue.timeValueSeconds(30),
                null
            )
        ) {
            assertEquals(1, reloaded.entries().size());
            assertEquals(1L, reloaded.entries().get(0).hitCount());
            assertEquals(expected, reloaded.entries().get(0).config().get("ratio"));
            assertEquals(0.0d, reloaded.entries().get(0).config().get("zero"));

            clock.set(2_000L);
            assertTrue(reloaded.recordUri("s3_ds", "s3://bucket/logs/*.parquet", Map.of("ratio", 1.1f, "zero", 0.0d), "parquet"));
            assertEquals(1, reloaded.entries().size());
            assertEquals(2L, reloaded.entries().get(0).hitCount());
        }
    }
}
