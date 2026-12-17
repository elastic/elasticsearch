/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.heap_attack;

import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;

import org.apache.http.client.config.RequestConfig;
import org.apache.http.util.EntityUtils;
import org.apache.lucene.tests.util.TimeUnits;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.TimeValue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.common.xcontent.support.XContentMapValues.extractValue;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.nullValue;

/**
 * Manual benchmark, run with {@code -Dtests.heap_attack.fillnull.parallel=true}: measures the memory footprint of several
 * {@code FROM idx | FILLNULL 0 ON *} queries running <b>concurrently</b>, to answer elastic/esql-planning#2419 - whether the
 * untracked per-column cost of {@code FILLNULL ON *} (the {@code Page} block-array copies no breaker accounts for) can stack
 * across parallel queries and push a node over the edge at the proposed 1000-column cap.
 * <p>
 * For each concurrency K it runs a sustained burst: K threads issue the query back-to-back for a fixed window while a sampler
 * records the heap and the request-breaker size of every node, from the moment the workers are released until they have all
 * finished. The breaker is the memory the engine tracks; the gap {@code heap - breaker} is a heuristic for everything it does not,
 * including the block-array copies, and not a bound on it: it also counts garbage that has not been collected yet. A node serves its
 * JVM stats from a cache refreshed on {@code monitor.jvm.refresh_interval} (about a second, and the interval cannot be lowered) and
 * reads the breaker live. Only a response that carries a new {@code jvm.timestamp} for the node gives a heap reading, so its cache was
 * refreshed since the previous poll; the other polls only add to the peak of the breaker. The refresh is on demand, by whichever
 * request first reads the cache once it has expired, which need not be this sampler, so a new {@code jvm.timestamp} does not mean this
 * poll refreshed it: the heap can be from that earlier refresh and the breaker from this request, up to one refresh interval apart.
 * That slack is why the gap is a heuristic and no assertion rests on it. The peak and median of these gaps over the burst are
 * reported. Comparing them for {@code fillnull} against the {@code baseline} (same query without {@code FILLNULL}) isolates
 * FILLNULL's untracked footprint, since the JVM's steady-state heap and the tracked block data are common to both.
 * <p>
 * A burst fails when a query fails for a reason other than a tripped breaker, when no query completes, when a node of the cluster
 * does not report in a sample, or when a node gives no heap reading inside the window, because its numbers would then not
 * measure what they claim to.
 * <p>
 * A sustained burst is used rather than one shot because a single 1000-column query finishes in ~100ms, far quicker than any
 * node-stats sampler can reliably catch its peak; keeping K queries in flight for a few seconds gives a stable peak and models
 * the sustained-concurrency scenario the issue is concerned with. Each burst is kept well under 5 minutes to stay clear of the
 * suite's out-of-memory backstop.
 */
@TimeoutSuite(millis = 180 * TimeUnits.MINUTE)
public class HeapAttackFillNullParallelIT extends HeapAttackFillNullTestCase {
    private static final String PARALLEL = "tests.heap_attack.fillnull.parallel";
    private static final String PARALLEL_FIELDS = PARALLEL + ".fields";
    private static final String PARALLEL_DOCS = PARALLEL + ".docs";
    private static final String PARALLEL_CONCURRENCY = PARALLEL + ".concurrency";
    private static final String PARALLEL_SHAPES = PARALLEL + ".shapes";
    private static final String PARALLEL_DURATION_SECONDS = PARALLEL + ".duration_seconds";

    private static final String DEFAULT_SHAPES = "MIXED_NULL,ALL_NULL";

    public void testParallelFillNull() throws Exception {
        assumeTrue(
            "set -D" + PARALLEL + "=true to run the FILLNULL parallel benchmark",
            Booleans.parseBoolean(System.getProperty(PARALLEL, "false"))
        );
        int fields = Integer.parseInt(System.getProperty(PARALLEL_FIELDS, "1000"));
        int docs = Integer.parseInt(System.getProperty(PARALLEL_DOCS, "1000"));
        long durationMillis = Long.parseLong(System.getProperty(PARALLEL_DURATION_SECONDS, "30")) * 1000;
        List<Integer> concurrencies = Arrays.stream(System.getProperty(PARALLEL_CONCURRENCY, "1,2,4,8").split(","))
            .map(s -> Integer.parseInt(s.trim()))
            .toList();
        List<Shape> shapes = Arrays.stream(System.getProperty(PARALLEL_SHAPES, DEFAULT_SHAPES).split(","))
            .map(s -> Shape.valueOf(s.trim()))
            .toList();

        allowFillNullOnAll(fields);
        // The nodes of the cluster as it is before the benchmark: a node that is gone later must fail a burst, not shrink the cluster.
        Set<String> nodeIds = nodeIds();
        for (Shape shape : shapes) {
            initWideIndex(fields, docs, shape);
            try {
                for (int concurrency : concurrencies) {
                    // baseline first so its peak does not include memory the fillnull run has not yet released
                    burst(shape, fields, docs, concurrency, durationMillis, nodeIds, "baseline", wideQuery(false, docs, false));
                    burst(shape, fields, docs, concurrency, durationMillis, nodeIds, "fillnull", wideQuery(true, docs, false));
                }
            } finally {
                deleteIndex(INDEX);
            }
        }
    }

    /**
     * Runs {@code concurrency} threads issuing {@code body} back-to-back for {@code durationMillis}, under a node sampler, and
     * logs one {@code FILLNULL_PARALLEL} line with the heap and breaker observed during the window. The window starts when the
     * workers are released, after the threads and the sampler are up.
     */
    private void burst(
        Shape shape,
        int fields,
        int docs,
        int concurrency,
        long durationMillis,
        Set<String> nodeIds,
        String variant,
        String body
    ) throws Exception {
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        AtomicLong completed = new AtomicLong();
        AtomicLong breakerTrips = new AtomicLong();
        AtomicLong errors = new AtomicLong();
        AtomicReference<Exception> firstError = new AtomicReference<>();
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicLong deadline = new AtomicLong();
        List<Thread> threads = new ArrayList<>(concurrency);

        for (int i = 0; i < concurrency; i++) {
            Thread thread = new Thread(() -> {
                ready.countDown();
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                while (cancelled.get() == false && System.nanoTime() < deadline.get()) {
                    try {
                        performQuery(body);
                        completed.incrementAndGet();
                    } catch (ResponseException e) {
                        if (isBreakerTrip(e)) {
                            // a tripped breaker is an expected outcome under load: count it and keep going
                            breakerTrips.incrementAndGet();
                        } else {
                            errors.incrementAndGet();
                            firstError.compareAndSet(null, e);
                            logger.warn("parallel [{}] query failed", variant, e);
                        }
                    } catch (IOException e) {
                        errors.incrementAndGet();
                        firstError.compareAndSet(null, e);
                        logger.warn("parallel [{}] query io error", variant, e);
                    }
                }
            }, "fillnull-parallel-" + variant + "-" + i);
            threads.add(thread);
            thread.start();
        }

        Map<String, Object> metrics = new LinkedHashMap<>();
        try (Sampler sampler = new Sampler(nodeIds)) {
            ready.await();
            // Recording is only a flag, so nothing waits for the stats request of the sampler between the deadline and the release.
            sampler.startRecording();
            long wallStart = System.nanoTime();
            deadline.set(wallStart + durationMillis * 1_000_000);
            start.countDown();
            for (Thread thread : threads) {
                thread.join();
            }
            long wallMillis = (System.nanoTime() - wallStart) / 1_000_000;
            sampler.stopRecording();
            sampler.stop();
            metrics.put("wall_ms", wallMillis);
            metrics.put("completed", completed.get());
            metrics.put("breaker_trips", breakerTrips.get());
            metrics.put("errors", errors.get());
            metrics.put("heap_peak_mb", sampler.maxHeapBytes / (1024 * 1024));
            metrics.put("breaker_peak_mb", sampler.maxBreakerBytes / (1024 * 1024));
            metrics.put("heap_minus_breaker_peak_mb", sampler.peakResidualBytes() / (1024 * 1024));
            metrics.put("heap_minus_breaker_median_mb", sampler.medianResidualBytes() / (1024 * 1024));
            metrics.put("gc_ms", sampler.gcMillisAfter - sampler.gcMillisBefore);
            metrics.put("samples", sampler.inWindowSamples);
            metrics.put("heap_readings", sampler.residuals.size());
            metrics.put("incomplete_samples", sampler.incompleteSamples);
            metrics.put("nodes_without_heap_reading", sampler.nodesWithoutHeapReading());
            if (sampler.failure != null) {
                metrics.put("sampler_error", sampler.failure.getClass().getSimpleName());
            }
        } finally {
            // Always signal the workers to stop before joining them: also when the sampler could not start, so that the workers that are
            // waiting at the gate are released only to give up, and when the wait for them was interrupted after the release, so that they
            // do not keep issuing queries until the deadline.
            cancelled.set(true);
            start.countDown();
            for (Thread thread : threads) {
                thread.join();
            }
        }
        StringJoiner line = new StringJoiner(" ");
        line.add("shape=" + shape).add("fields=" + fields).add("docs=" + docs).add("concurrency=" + concurrency).add("variant=" + variant);
        metrics.forEach((k, v) -> line.add(k + "=" + v));
        logger.info("FILLNULL_PARALLEL {}", line);

        // The line is logged first, so the numbers stay visible, but a burst that did not measure what it claims fails the test.
        if (errors.get() > 0) {
            throw new AssertionError("[" + variant + "] a query failed for a reason other than the breaker", firstError.get());
        }
        assertThat("[" + variant + "] no query completed", completed.get(), greaterThan(0L));
        assertThat("[" + variant + "] no sample was taken while the burst ran", (Long) metrics.get("samples"), greaterThan(0L));
        assertThat("[" + variant + "] a node did not report in a sample", metrics.get("incomplete_samples"), equalTo(0L));
        assertThat("[" + variant + "] no heap reading inside the window", metrics.get("nodes_without_heap_reading"), equalTo(Set.of()));
        assertThat("[" + variant + "] the sampler failed", metrics.get("sampler_error"), nullValue());
    }

    /** The ids of the nodes of the cluster. */
    @SuppressWarnings("unchecked")
    private Set<String> nodeIds() throws IOException {
        Request request = new Request("GET", "/_nodes");
        request.addParameter("filter_path", "nodes.*.name");
        return Set.copyOf(((Map<String, Object>) responseAsMap(adminClient().performRequest(request)).get("nodes")).keySet());
    }

    /** Whether the failure is the request breaker rejecting the query, which a burst under memory pressure is expected to see. */
    private static boolean isBreakerTrip(ResponseException e) {
        if (e.getResponse().getStatusLine().getStatusCode() != 429) {
            return false;
        }
        try {
            return EntityUtils.toString(e.getResponse().getEntity()).contains("circuit_breaking_exception");
        } catch (IOException | RuntimeException ignored) {
            return false;
        }
    }

    /**
     * Issues one {@code _query} with the raw client, draining the response. Deliberately does not go through
     * {@link #query}, whose per-call {@code TestThreadPool} out-of-memory backstop would add heap churn to a tight loop and
     * blur the measurement; a sustained burst stays far under the 5-minute backstop window anyway.
     */
    private void performQuery(String body) throws IOException {
        Request request = new Request("POST", "/_query");
        request.addParameter("error_trace", "");
        request.addParameter("filter_path", "took");
        request.setJsonEntity(body.replace("\n", "\\n"));
        request.setOptions(
            RequestOptions.DEFAULT.toBuilder()
                .setRequestConfig(RequestConfig.custom().setSocketTimeout(Math.toIntExact(TimeValue.timeValueMinutes(1).millis())).build())
                .setWarningsHandler(WarningsHandler.PERMISSIVE)
        );
        Response response = client().performRequest(request);
        EntityUtils.consumeQuietly(response.getEntity());
    }

    private static long number(Object value) {
        return value instanceof Number n ? n.longValue() : 0;
    }

    /**
     * Samples request-breaker and heap usage on every node while a burst runs; breakers expose no peak of their own. Only the samples
     * taken between {@link #startRecording} and {@link #stopRecording} count towards the results: the samples that bracket the burst
     * are idle, and only supply the GC totals. A node caches its JVM stats for about a second and reads the breaker live, so a heap
     * reading is only taken from a response that carries a new {@code jvm.timestamp} for the node, which means the cache was refreshed
     * since the previous poll. A poll that reuses the cache, which may be from before the window, adds to the peak of the breaker only.
     * The heap and the breaker of a counted response need not be from the same instant - see the class Javadoc on why the gap is a
     * heuristic.
     */
    private final class Sampler implements AutoCloseable {
        private static final String STATS = "/_nodes/stats/jvm,breaker";
        private static final String STATS_FILTER = "_nodes.failed,nodes.*.jvm.timestamp,"
            + "nodes.*.jvm.mem.heap_used_in_bytes,nodes.*.jvm.gc.collectors.*.collection_time_in_millis,"
            + "nodes.*.breakers.request.estimated_size_in_bytes";

        private final Thread thread;
        private final Set<String> expectedNodeIds;
        private volatile boolean stopped;
        private volatile boolean recording;
        private volatile long maxHeapBytes;
        private volatile long maxBreakerBytes;
        private volatile long inWindowSamples;
        private volatile long incompleteSamples;
        private volatile Exception failure;
        /** The gap between the heap and the breaker of each response in the window that carried a new heap reading. */
        private final List<Long> residuals = Collections.synchronizedList(new ArrayList<>());
        /** By node: the {@code jvm.timestamp} of the last response, which tells a refreshed reading from a cached one. */
        private final Map<String, Long> lastTimestamp = new HashMap<>();
        /** By node: how many heap readings the window has given. */
        private final Map<String, Integer> heapReadings = new HashMap<>();
        private final long gcMillisBefore;
        private long gcMillisAfter;

        Sampler(Set<String> expectedNodeIds) throws IOException {
            this.expectedNodeIds = expectedNodeIds;
            gcMillisBefore = sample();
            thread = new Thread(() -> {
                while (stopped == false) {
                    try {
                        sample();
                        Thread.sleep(100);
                    } catch (IOException | RuntimeException | InterruptedException e) {
                        failure = e;
                        return;
                    }
                }
            }, "fillnull-parallel-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        /** From now on the samples count towards the results. This does not wait for a sample that is being taken. */
        void startRecording() {
            recording = true;
        }

        /** The samples no longer count towards the results. */
        void stopRecording() {
            recording = false;
        }

        /** Waits for the sampling thread so the final sample does not race it, then takes that sample, which is idle. */
        void stop() throws IOException {
            close();
            gcMillisAfter = sample();
        }

        /** The nodes of the cluster that gave no heap reading in the window. */
        synchronized Set<String> nodesWithoutHeapReading() {
            Set<String> missing = new TreeSet<>(expectedNodeIds);
            missing.removeAll(heapReadings.keySet());
            return missing;
        }

        long peakResidualBytes() {
            synchronized (residuals) {
                return residuals.isEmpty() ? 0 : Collections.max(residuals);
            }
        }

        long medianResidualBytes() {
            List<Long> sorted;
            synchronized (residuals) {
                sorted = new ArrayList<>(residuals);
            }
            Collections.sort(sorted);
            return sorted.isEmpty() ? 0 : sorted.get(sorted.size() / 2);
        }

        /** Takes one sample, records it if the window is open, and returns the total GC time across all nodes and collectors. */
        @SuppressWarnings("unchecked")
        private synchronized long sample() throws IOException {
            // Snapshot the window before the request: a poll that started while idle must not count even if recording turns on while it
            // is in flight, and one still running when the window closes must not either. Counting only polls that both start and finish
            // inside the window keeps an idle reading out of the burst peaks and the per-node in-window heap check.
            boolean recordingAtStart = recording;
            Request request = new Request("GET", STATS);
            request.addParameter("filter_path", STATS_FILTER);
            Map<String, Object> response = responseAsMap(adminClient().performRequest(request));
            boolean record = recordingAtStart && recording;
            Map<String, Object> nodes = (Map<String, Object>) response.get("nodes");
            // Every sample must have every node, also the ones outside the window: the GC totals are the difference of two of them.
            if (nodes.keySet().equals(expectedNodeIds) == false || number(extractValue(response, "_nodes", "failed")) > 0) {
                incompleteSamples++;
            }
            if (record) {
                inWindowSamples++;
            }
            long gcMillis = 0;
            for (Map.Entry<String, Object> entry : nodes.entrySet()) {
                Map<?, ?> stats = (Map<?, ?>) entry.getValue();
                long heap = number(extractValue(stats, "jvm", "mem", "heap_used_in_bytes"));
                long breaker = number(extractValue(stats, "breakers", "request", "estimated_size_in_bytes"));
                long timestamp = number(extractValue(stats, "jvm", "timestamp"));
                Long previous = lastTimestamp.put(entry.getKey(), timestamp);
                if (record) {
                    maxBreakerBytes = Math.max(maxBreakerBytes, breaker);
                    // A new timestamp means the node's JVM-stats cache was refreshed since the last poll - by this request or another -
                    // so this is a distinct heap reading. The heap is from that refresh and the breaker is live; see the class Javadoc.
                    if (previous == null || previous != timestamp) {
                        maxHeapBytes = Math.max(maxHeapBytes, heap);
                        residuals.add(heap - breaker);
                        heapReadings.merge(entry.getKey(), 1, Integer::sum);
                    }
                }
                if (extractValue(stats, "jvm", "gc", "collectors") instanceof Map<?, ?> collectors) {
                    for (Object collector : collectors.values()) {
                        gcMillis += number(((Map<?, ?>) collector).get("collection_time_in_millis"));
                    }
                }
            }
            return gcMillis;
        }

        @Override
        public void close() {
            stopped = true;
            try {
                thread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
