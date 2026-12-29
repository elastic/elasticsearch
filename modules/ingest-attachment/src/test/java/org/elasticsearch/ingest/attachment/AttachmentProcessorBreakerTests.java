/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.ingest.attachment;

import org.apache.commons.io.IOUtils;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.unit.RelativeByteSizeValue;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.ingest.IngestDocument;
import org.elasticsearch.ingest.RandomDocumentPicks;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker.CATEGORY_INGEST_ATTACHMENT;
import static org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker.CIRCUIT_BREAKER_CATEGORY_ATTRIBUTE;
import static org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker.CIRCUIT_BREAKER_TYPE_ATTRIBUTE;
import static org.hamcrest.Matchers.equalTo;

/**
 * The processor charges the request circuit breaker for the memory an attachment takes, using a real breaker service without real
 * memory tracking, so that only the processor's own charges count.
 */
public class AttachmentProcessorBreakerTests extends ESTestCase {

    // records the breaker's own metrics
    private RecordingMeterRegistry meterRegistry;

    private CircuitBreaker requestBreaker(ByteSizeValue limit) {
        meterRegistry = new RecordingMeterRegistry();
        Settings settings = Settings.builder()
            .put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false)
            .put(HierarchyCircuitBreakerService.TOTAL_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), "100%")
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), limit)
            .build();
        HierarchyCircuitBreakerService service = new HierarchyCircuitBreakerService(
            new CircuitBreakerMetrics(new TelemetryProvider.NoopTelemetryProvider() {
                @Override
                public MeterRegistry getMeterRegistry() {
                    return meterRegistry;
                }
            }),
            settings,
            List.of(),
            new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        return service.getBreaker(CircuitBreaker.REQUEST);
    }

    private AttachmentProcessor processor(CircuitBreaker breaker, boolean removeBinary) {
        SetOnce<AttachmentIngestMetrics> metrics = new SetOnce<>();
        metrics.set(new AttachmentIngestMetrics(new RecordingMeterRegistry()));
        SetOnce<CircuitBreaker> breakerRef = new SetOnce<>();
        breakerRef.set(breaker);
        return new AttachmentProcessor(
            randomAlphaOfLength(10),
            null,
            "source_field",
            "target_field",
            // detecting the language of a large text is slow and charges nothing, so these tests leave it out
            EnumSet.complementOf(EnumSet.of(AttachmentProcessor.Property.LANGUAGE)),
            -1,
            false,
            null,
            null,
            removeBinary,
            -1,
            new RelativeByteSizeValue(ByteSizeValue.MINUS_ONE),
            "",
            metrics,
            breakerRef
        );
    }

    public void testAttachmentReleasesEverythingItCharged() throws Exception {
        CircuitBreaker breaker = requestBreaker(ByteSizeValue.ofMb(10));
        AttachmentProcessor processor = processor(breaker, randomBoolean());
        int chars = 100_000;
        IngestDocument document = document(base64(text(chars)));

        processor.execute(document);

        assertThat(document.getFieldValue("target_field.content", String.class).length(), equalTo(chars));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertRejections(0);
    }

    /** The text alone exceeds the limit, so the breaker trips inside Tika while the text is extracted. */
    public void testTripWhileExtractingText() throws Exception {
        CircuitBreaker breaker = requestBreaker(ByteSizeValue.ofMb(4));
        AttachmentProcessor processor = processor(breaker, true);
        // a byte[] source needs no decoding, so nothing is charged before Tika runs
        Object source = text(6_000_000).getBytes(StandardCharsets.UTF_8);
        IngestDocument document = document(source);

        CircuitBreakingException e = expectThrows(CircuitBreakingException.class, () -> processor.execute(document));
        assertThat(e.status(), equalTo(RestStatus.TOO_MANY_REQUESTS));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertUnchanged(document, source);
        assertRejections(1);
    }

    /** The decoded bytes of a base64 source alone exceed the limit. */
    public void testTripWhileDecoding() throws Exception {
        CircuitBreaker breaker = requestBreaker(ByteSizeValue.ofMb(2));
        AttachmentProcessor processor = processor(breaker, true);
        String source = base64(text(3_000_000));
        IngestDocument document = document(source);

        expectThrows(CircuitBreakingException.class, () -> processor.execute(document));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertUnchanged(document, source);
        assertRejections(1);
    }

    /** The chunks fit, but not together with the joined content, so the breaker trips before the document is changed. */
    public void testTripBeforeJoiningText() throws Exception {
        int chars = 2_000_000;
        // a byte[] source needs no decoding, so only the chunks are charged while the text is extracted
        CircuitBreaker breaker = requestBreaker(ByteSizeValue.ofBytes(chars * 3L / 2));
        AttachmentProcessor processor = processor(breaker, true);
        byte[] source = text(chars).getBytes(StandardCharsets.UTF_8);
        IngestDocument document = document(source);

        expectThrows(CircuitBreakingException.class, () -> processor.execute(document));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertUnchanged(document, source);
        assertRejections(1);
    }

    public void testParseFailureReleasesEverything() throws Exception {
        CircuitBreaker breaker = requestBreaker(ByteSizeValue.ofMb(10));
        AttachmentProcessor processor = processor(breaker, randomBoolean());
        IngestDocument document = document(base64(sampleFile("encrypted.pdf")));

        expectThrows(ElasticsearchParseException.class, () -> processor.execute(document));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertRejections(0);
    }

    /**
     * Attachments processed at once share the limit: some or all may trip, but every charge is released and the full limit is
     * available again afterwards.
     */
    public void testConcurrentAttachments() throws Exception {
        int chars = 1_000_000;
        // a byte[] source charges about twice the text at its peak, so about three attachments fit at once
        CircuitBreaker breaker = requestBreaker(ByteSizeValue.ofBytes(chars * 6L));
        AttachmentProcessor processor = processor(breaker, randomBoolean());
        byte[] source = text(chars).getBytes(StandardCharsets.UTF_8);

        int threads = between(2, 8);
        CyclicBarrier barrier = new CyclicBarrier(threads);
        AtomicInteger completed = new AtomicInteger();
        AtomicInteger tripped = new AtomicInteger();
        List<Thread> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            Thread worker = new Thread(() -> {
                try {
                    barrier.await();
                    for (int i = 0; i < 3; i++) {
                        try {
                            processor.execute(document(source));
                            completed.incrementAndGet();
                        } catch (CircuitBreakingException e) {
                            tripped.incrementAndGet();
                        }
                    }
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
            workers.add(worker);
            worker.start();
        }
        for (Thread worker : workers) {
            worker.join();
        }

        assertThat(completed.get() + tripped.get(), equalTo(threads * 3));
        // whether any concurrent attachment completes depends on scheduling: the joined content is charged in one piece and can
        // keep losing to the other attachments' small chunk charges, so only the accounting is checked here
        assertThat(breaker.getUsed(), equalTo(0L));
        assertRejections(tripped.get());

        // nothing leaked: on its own, an attachment fits again
        IngestDocument alone = document(source);
        processor.execute(alone);
        assertThat(alone.getFieldValue("target_field.content", String.class).length(), equalTo(chars));
        assertThat(breaker.getUsed(), equalTo(0L));
        assertRejections(tripped.get());
    }

    public void testBase64DecodedLength() {
        for (int i = 0; i < 100; i++) {
            byte[] bytes = randomByteArrayOfLength(between(0, 100));
            Base64.Encoder encoder = randomBoolean() ? Base64.getEncoder() : Base64.getEncoder().withoutPadding();
            assertThat(AttachmentProcessor.base64DecodedLength(encoder.encodeToString(bytes)), equalTo((long) bytes.length));
        }
    }

    /**
     * Only the attachment processor charges the request breaker in these tests, so its trips are the attachment rejections. Also
     * checks that every release was labeled like its charge, so the held memory of the attachment category is back to zero.
     */
    private void assertRejections(long expected) {
        long rejections = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, CircuitBreakerMetrics.ES_BREAKER_TRIP_COUNT_TOTAL)
            .stream()
            .filter(m -> CircuitBreaker.REQUEST.equals(m.attributes().get(CIRCUIT_BREAKER_TYPE_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
        assertThat(rejections, equalTo(expected));
        long held = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_UP_DOWN_COUNTER, CircuitBreakerMetrics.ES_BREAKER_MEMORY_HELD)
            .stream()
            .filter(AttachmentProcessorBreakerTests::isIngestAttachment)
            .mapToLong(Measurement::getLong)
            .sum();
        assertThat(held, equalTo(0L));
    }

    private static boolean isIngestAttachment(Measurement measurement) {
        return CATEGORY_INGEST_ATTACHMENT.equals(measurement.attributes().get(CIRCUIT_BREAKER_CATEGORY_ATTRIBUTE));
    }

    /** A rejected attachment leaves the document as it was, for on_failure handlers. */
    private static void assertUnchanged(IngestDocument document, Object source) {
        assertThat(document.getFieldValue("source_field", Object.class), equalTo(source));
        assertFalse(document.hasField("target_field"));
    }

    private static IngestDocument document(Object source) {
        Map<String, Object> document = new HashMap<>();
        document.put("source_field", source);
        return RandomDocumentPicks.randomIngestDocument(random(), document);
    }

    private static String base64(String text) {
        return base64(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String base64(byte[] bytes) {
        return Base64.getEncoder().encodeToString(bytes);
    }

    /**
     * Space-separated ASCII words, exactly {@code chars} long and without whitespace at either end. Starts with a fixed word, because
     * Tika detects the type from the first bytes and random letters can match a file signature, such as {@code MZ} for executables.
     */
    private static String text(int chars) {
        StringBuilder sb = new StringBuilder(chars).append("Text ");
        while (sb.length() < chars) {
            sb.append(randomAlphaOfLengthBetween(1, 10)).append(' ');
        }
        sb.setLength(chars - 1);
        return sb.append('.').toString();
    }

    private static byte[] sampleFile(String filename) throws Exception {
        try (
            InputStream is = AttachmentProcessorBreakerTests.class.getResourceAsStream(
                "/org/elasticsearch/ingest/attachment/test/sample-files/" + filename
            )
        ) {
            return IOUtils.toByteArray(is);
        }
    }
}
