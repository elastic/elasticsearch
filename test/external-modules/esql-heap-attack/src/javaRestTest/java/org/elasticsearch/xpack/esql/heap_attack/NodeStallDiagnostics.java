/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.xpack.esql.heap_attack;

import org.apache.http.client.config.RequestConfig;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.ParameterizedMessage;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.test.rest.ESRestTestCase;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Samples the nodes of a cluster while a test keeps them busy, and logs what each node reports, so that a node that stops answering
 * leaves a record of what it was doing before, and of what the other nodes were doing while it did not answer.
 * <p>
 * A node that misses its health checks while a heap-attack test runs is dropped from the cluster, and the test then fails with a 502
 * that says only that the node disconnected, as in <a href="https://github.com/elastic/elasticsearch/issues/168351">#168351</a>.
 * The logs of the nodes say it was not a pause of the garbage collector, and do not say what else it was. Each node is asked about
 * itself, by the client of that node, once every {@link #PERIOD_MILLIS} milliseconds, with a short timeout, and each node has a
 * sampler of its own, so that a node that does not answer does not delay the reading of the others. A reading that fails, or takes
 * longer than {@link #SLOW_MILLIS}, is logged as a warning, and then the hot threads of the nodes that do answer are logged too, at
 * most {@link #MAX_HOT_THREAD_CAPTURES} times as they are long.
 * <p>
 * On Linux the machine is sampled too, for the stalls that it reports for CPU, memory and I/O and the CPU time that its hypervisor
 * took, see {@link HostPressure}: a node that stops answering while the machine reports none of them stalled by itself, and one that
 * stops while it does was not run by the machine.
 * <p>
 * The lines are logged at {@code INFO} and are shown only when the test fails, or with {@code -Dtests.output=always}. A job of CI that
 * passes keeps neither, so when the system property {@value #DIRECTORY_PROPERTY} names a directory, every line is also appended to a file in
 * it, for CI to upload as an artifact whatever the outcome.
 */
final class NodeStallDiagnostics implements Closeable {

    /** The statistics that tell a stalled node from a busy one: its heap and collections, CPU, thread pools, breakers and transport. */
    private static final String STATS = "/_nodes/_local/stats/jvm,process,os,thread_pool,transport,breaker";
    private static final String HOT_THREADS = "/_nodes/_local/hot_threads?threads=8&interval=200ms&type=cpu&ignore_idle_threads=true";
    private static final long PERIOD_MILLIS = 2_000;
    /** The time that a node has to answer a reading. A node that does not is stalled or is being starved of CPU or network. */
    private static final int READING_TIMEOUT_MILLIS = 4_000;
    private static final long SLOW_MILLIS = 1_000;
    private static final int MAX_HOT_THREAD_CAPTURES = 3;
    private static final int HOT_THREADS_CHARS = 12_000;
    /** The directory for the file that every line is appended to, in addition to the log. Nothing is written if it is not set. */
    static final String DIRECTORY_PROPERTY = "tests.stall.diagnostics.dir";

    private final List<RestClient> nodes;
    private final Logger logger;
    private final long startNanos = System.nanoTime();
    private final ScheduledExecutorService samplers;
    private final ScheduledExecutorService capturer = Executors.newSingleThreadScheduledExecutor(daemon("stall-diagnostics-hot-threads"));
    private final AtomicInteger hotThreadCaptures = new AtomicInteger();
    private final long[] previousGcMillis;
    private final long[] previousGcCount;
    private final HostPressure host = new HostPressure();
    /** Where the lines are also written, or {@code null}. */
    private final Path file;

    NodeStallDiagnostics(List<RestClient> nodes, Logger logger) {
        this.nodes = List.copyOf(nodes);
        this.logger = logger;
        this.file = fileInDirectoryOfProperty();
        this.previousGcMillis = new long[nodes.size()];
        this.previousGcCount = new long[nodes.size()];
        this.samplers = Executors.newScheduledThreadPool(nodes.size() + 1, daemon("stall-diagnostics"));
        for (int node = 0; node < nodes.size(); node++) {
            int n = node;
            samplers.scheduleWithFixedDelay(() -> sample(n), 0, PERIOD_MILLIS, TimeUnit.MILLISECONDS);
        }
        samplers.scheduleWithFixedDelay(this::sampleHost, 0, PERIOD_MILLIS, TimeUnit.MILLISECONDS);
        info("stall diagnostics: sampling {} nodes every {} ms, a reading is slow after {} ms", nodes.size(), PERIOD_MILLIS, SLOW_MILLIS);
    }

    /** Logs a line, and appends it to the file, see {@link #DIRECTORY_PROPERTY}. For the lines of the test about what its clients saw too. */
    void info(String pattern, Object... args) {
        logger.info(pattern, args);
        append(pattern, args);
    }

    /** Like {@link #info}, at {@code WARN}. */
    void warn(String pattern, Object... args) {
        logger.warn(pattern, args);
        append(pattern, args);
    }

    private Path fileInDirectoryOfProperty() {
        String directory = System.getProperty(DIRECTORY_PROPERTY);
        if (directory == null || directory.isEmpty()) {
            return null;
        }
        try {
            Path dir = Path.of(directory);
            Files.createDirectories(dir);
            return dir.resolve("stall-diagnostics-" + System.currentTimeMillis() + ".log");
        } catch (IOException | RuntimeException e) {
            logger.warn("stall diagnostics: cannot write to [{}]: {}", directory, e.toString());
            return null;
        }
    }

    private synchronized void append(String pattern, Object... args) {
        if (file == null) {
            return;
        }
        try {
            Files.writeString(
                file,
                ParameterizedMessage.format(pattern, args) + "\n",
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
            );
        } catch (IOException | RuntimeException e) {
            // The log has the line too. Do not let a full disk stop the sampling.
        }
    }

    private void sample(int node) {
        long begin = System.nanoTime();
        try {
            Request request = new Request("GET", STATS);
            request.setOptions(RequestOptions.DEFAULT.toBuilder().setRequestConfig(timeouts()));
            Response response = nodes.get(node).performRequest(request);
            long took = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
            String line = describe(node, ESRestTestCase.entityAsMap(response));
            if (took >= SLOW_MILLIS) {
                warn("stall diagnostics {} node[{}] SLOW reading, answered after {} ms: {}", elapsed(), node, took, line);
                captureHotThreadsOfOthers(node);
            } else {
                info("stall diagnostics {} node[{}] {} ms: {}", elapsed(), node, took, line);
            }
        } catch (Exception e) {
            if (samplers.isShutdown()) {
                // Interrupted by close(), when the test is over: not a node that did not answer.
                return;
            }
            long took = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
            warn("stall diagnostics {} node[{}] NO ANSWER after {} ms: {}", elapsed(), node, took, e.toString());
            captureHotThreadsOfOthers(node);
        }
    }

    /**
     * What the machine says about itself, see {@link HostPressure}. If the nodes stall while the machine reports no pressure and no
     * stolen CPU time, the stall is in the nodes. If it reports either, the machine did not run them.
     */
    private void sampleHost() {
        String line = host.sample();
        if (line.isEmpty() == false) {
            info("stall diagnostics {} host: {}", elapsed(), line);
        }
    }

    private static RequestConfig timeouts() {
        return RequestConfig.custom()
            .setConnectTimeout(READING_TIMEOUT_MILLIS)
            .setConnectionRequestTimeout(READING_TIMEOUT_MILLIS)
            .setSocketTimeout(READING_TIMEOUT_MILLIS)
            .build();
    }

    /** What the other nodes were doing while this one did not answer. At most a few times, as the output is long. */
    private void captureHotThreadsOfOthers(int stalled) {
        if (hotThreadCaptures.incrementAndGet() > MAX_HOT_THREAD_CAPTURES) {
            return;
        }
        capturer.execute(() -> {
            for (int node = 0; node < nodes.size(); node++) {
                long begin = System.nanoTime();
                try {
                    Request request = new Request("GET", HOT_THREADS);
                    request.setOptions(RequestOptions.DEFAULT.toBuilder().setRequestConfig(timeouts()));
                    Response response = nodes.get(node).performRequest(request);
                    String text = new String(response.getEntity().getContent().readAllBytes(), StandardCharsets.UTF_8);
                    if (text.length() > HOT_THREADS_CHARS) {
                        text = text.substring(0, HOT_THREADS_CHARS) + "\n... (cut)";
                    }
                    warn("stall diagnostics {} hot threads of node[{}], while node[{}] was slow:\n{}", elapsed(), node, stalled, text);
                } catch (Exception e) {
                    long took = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
                    warn("stall diagnostics {} hot threads of node[{}]: no answer after {} ms: {}", elapsed(), node, took, e.toString());
                }
            }
        });
    }

    @SuppressWarnings("unchecked")
    private String describe(int node, Map<String, Object> stats) {
        Map<String, Object> nodeStats = (Map<String, Object>) ((Map<String, Object>) stats.get("nodes")).values().iterator().next();
        long gcMillis = number(nodeStats, "jvm", "gc", "collectors", "young", "collection_time_in_millis") + number(
            nodeStats,
            "jvm",
            "gc",
            "collectors",
            "old",
            "collection_time_in_millis"
        );
        long gcCount = number(nodeStats, "jvm", "gc", "collectors", "young", "collection_count") + number(
            nodeStats,
            "jvm",
            "gc",
            "collectors",
            "old",
            "collection_count"
        );
        String gc = String.format(Locale.ROOT, "+%d ms in %d", gcMillis - previousGcMillis[node], gcCount - previousGcCount[node]);
        previousGcMillis[node] = gcMillis;
        previousGcCount[node] = gcCount;
        return String.format(
            Locale.ROOT,
            "heap=%s%% gc=%s | cpu process=%s%% os=%s%% load=%s | esql_worker active=%s queue=%s | search active=%s queue=%s "
                + "| breaker request=%s tripped=%s inflight=%s | transport open=%s rx=%s tx=%s",
            get(nodeStats, "jvm", "mem", "heap_used_percent"),
            gc,
            get(nodeStats, "process", "cpu", "percent"),
            get(nodeStats, "os", "cpu", "percent"),
            get(nodeStats, "os", "cpu", "load_average", "1m"),
            get(nodeStats, "thread_pool", "esql_worker", "active"),
            get(nodeStats, "thread_pool", "esql_worker", "queue"),
            get(nodeStats, "thread_pool", "search", "active"),
            get(nodeStats, "thread_pool", "search", "queue"),
            megabytes(nodeStats, "breakers", "request", "estimated_size_in_bytes"),
            get(nodeStats, "breakers", "request", "tripped"),
            megabytes(nodeStats, "breakers", "inflight_requests", "estimated_size_in_bytes"),
            get(nodeStats, "transport", "server_open"),
            megabytes(nodeStats, "transport", "rx_size_in_bytes"),
            megabytes(nodeStats, "transport", "tx_size_in_bytes")
        );
    }

    @SuppressWarnings("unchecked")
    private static Object get(Map<String, Object> map, String... path) {
        Object current = map;
        for (String key : path) {
            if (current instanceof Map<?, ?> m && m.containsKey(key)) {
                current = ((Map<String, Object>) m).get(key);
            } else {
                return "?";
            }
        }
        return current;
    }

    private static long number(Map<String, Object> map, String... path) {
        return get(map, path) instanceof Number n ? n.longValue() : 0L;
    }

    private static String megabytes(Map<String, Object> map, String... path) {
        return get(map, path) instanceof Number n ? (n.longValue() / (1024 * 1024)) + "mb" : "?";
    }

    private String elapsed() {
        return String.format(Locale.ROOT, "+%.1fs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos) / 1000.0);
    }

    private static java.util.concurrent.ThreadFactory daemon(String name) {
        return r -> {
            Thread thread = new Thread(r, name);
            thread.setDaemon(true);
            return thread;
        };
    }

    @Override
    public void close() {
        samplers.shutdownNow();
        capturer.shutdownNow();
        try {
            samplers.awaitTermination(5, TimeUnit.SECONDS);
            capturer.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
