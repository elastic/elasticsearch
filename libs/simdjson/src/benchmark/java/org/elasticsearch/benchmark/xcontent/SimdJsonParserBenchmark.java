/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.xcontent;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.cluster.routing.RoutingExtractor;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.simdjson.SimdJsonParserPool;
import org.elasticsearch.simdjson.SimdJsonSupport;
import org.elasticsearch.sourcebatch.LeafSink;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentType;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.util.Arrays;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Compares simdjson-backed vs Jackson-backed parsing through the full {@link EscfEncoder} pipeline,
 * matching the actual bulk indexing usage pattern: parse, flatten, stage into columnar row buffer,
 * commit, and build the partition.
 *
 * <p>Benchmark methods exercise the same documents through different parser paths:
 * <ul>
 *   <li>{@code simdJsonEncode} — uses the default {@link EscfEncoder} which dispatches to the
 *       direct walker (SIMD stage 1 + fused walk) for eligible documents.</li>
 *   <li>{@code jacksonEncode} — uses an {@link EscfEncoder} with SIMD disabled, forcing all
 *       documents through Jackson's {@code ESUTF8StreamJsonParser}.</li>
 * </ul>
 *
 * <h2>Mirroring the production lifecycle</h2>
 *
 * <p>One invocation stands in for one bulk request against one concrete index, so that the costs
 * that are paid per bulk rather than per document land inside the measured region:
 * <ul>
 *   <li>{@code mappingCount} fresh {@link EscfEncoder}s are constructed per invocation and closed
 *       at the end, matching {@code BulkBatchEncoders}, which creates one encoder per concrete
 *       index in a bulk and closes it once the shard requests are dispatched. Each encoder resolves
 *       its thread's parser from {@link SimdJsonParserPool} at construction and publishes learned
 *       field names on close, so both of those per-bulk costs are measured.</li>
 *   <li>{@code docCount} spans realistic bulk sizes. The small values are the interesting ones for
 *       per-bulk overhead: at 10k documents the per-encoder work is amortized to invisibility,
 *       which is not representative of a typical bulk.</li>
 *   <li>Rows are committed across {@code shardCount} partitions, round-robin or, with {@code routing}, to the shard the
 *       index's routing extractor computes, and each partition is built separately, matching
 *       {@code BulkBatchEncoders.finalizeBatches}, which calls {@code buildPartition} once per destination shard on the
 *       same encoder.</li>
 * </ul>
 *
 * <p>Not covered: sources are all zero-offset {@code BytesArray}, whereas bulk items are usually
 * array-backed slices with a non-zero {@code arrayOffset()} and occasionally composite (which takes
 * the encoder's scratch-copy path); and a single index per invocation means every encoder on a
 * thread shares one warm field name cache, so the cost of a bulk fanning out across indices with
 * differing mappings is not exercised.
 *
 * <p><strong>Shapes.</strong> {@code analytics} is {@link AnalyticsDocs}: wide, flat documents whose field count,
 * string mix, integer widths and escape density were measured on real web-analytics data, so it exercises
 * the escaped-string path as well as the plain ones. {@code small_sparse} and {@code otel_nested} are hand-written.
 * {@code arrays} is hand-written too, and covers every kind of array: string arrays with and without escapes,
 * numeric arrays, an array of objects and a mixed-type array. {@code objects_in_arrays}, also hand-written, has most of
 * its string values in objects inside arrays, which the encoder serializes on their own.
 *
 * <p><strong>Running.</strong> Defaults cover two document shapes; {@code otel_nested}, {@code arrays},
 * {@code objects_in_arrays} and other parameters are available via {@code -p}.
 * <pre>{@code
 * # Single-threaded (default):
 * ./gradlew :libs:simdjson:benchmark --args "SimdJsonParserBenchmark \
 *   -rf json -rff build/jmh-result.json" | tee /tmp/bench/simdjson_vs_jackson
 *
 * # Multi-threaded (8 threads):
 * ./gradlew :libs:simdjson:benchmark --args "SimdJsonParserBenchmark \
 *   -t 8 -rf json -rff build/jmh-result.json" | tee /tmp/bench/simdjson_vs_jackson_mt
 *
 * # All shapes, single bulk size:
 * ./gradlew :libs:simdjson:benchmark --args "SimdJsonParserBenchmark \
 *   -p shape=analytics,otel_nested,small_sparse,arrays,objects_in_arrays -p docCount=1000"
 *
 * # An index routed on a field of the document, so the encoder has a sink:
 * ./gradlew :libs:simdjson:benchmark --args "SimdJsonParserBenchmark \
 *   -p routing=none,routing_path -p docCount=1000"
 *
 * # Index fan-out, which is what prices the shared field name table:
 * ../gradlew run --args "org.elasticsearch.benchmark.xcontent.SimdJsonParserBenchmark \
 *   -p mappingCount=1,5,20 -p docCount=1000 -p shape=analytics"
 * }</pre>
 */
@Fork(value = 1, jvmArgsAppend = { "--add-modules=jdk.incubator.vector" })
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Threads(Threads.MAX)
@State(Scope.Thread)
public class SimdJsonParserBenchmark {

    /**
     * Documents per bulk. Spans typical client bulk sizes; the small end is where per-bulk costs
     * such as encoder construction and field name publishing are actually visible.
     */
    @Param({ "100", "1000", "10000" })
    private int docCount;

    @Param({ "42" })
    private long seed;

    /**
     * Destination shards for the index, i.e. how many partitions the encoder fans rows out to and
     * how many times {@code buildPartition} is called per bulk.
     */
    @Param({ "5" })
    private int shardCount;

    /**
     * Concrete indices the bulk fans out to, each with its own encoder and its own field name set.
     * This is what prices the shared field name table: at {@code 1} every document has the same
     * fields and the cache is warm after the first one, whereas a shipper writing to many data
     * streams presents a different mapping per index and the table has to accumulate all of them.
     *
     * <p>Field names are made mapping-specific by suffixing them, so raising this genuinely widens
     * the name set rather than just splitting the same documents across more encoders.
     */
    @Param({ "1" })
    private int mappingCount;

    /**
     * Document shape. {@code otel_nested}, {@code arrays} and {@code objects_in_arrays} are omitted by default to keep the
     * parameter matrix small; pass them explicitly with {@code -p shape=...}.
     */
    @Param({ "analytics", "small_sparse" })
    private String shape;

    /**
     * Percentage of generated string values that carry a {@code \n} escape. Defaults to 0 so the
     * standard matrix is unchanged; pass {@code -p escapePercent=0,10} to measure the unescaping
     * path, which no shape exercises otherwise.
     */
    @Param({ "0" })
    private int escapePercent;

    /**
     * How the index routes documents. {@code none} routes on the id, so documents are encoded without a sink. With
     * {@code routing_path} the index has {@code index.routing_path} set to a string field of the shape (see
     * {@link #setUpRoutingPath}), so each document is encoded with the index's {@link RoutingExtractor} as the sink and
     * committed to the shard it computes, as {@code BulkBatchEncoders} does. Pass {@code -p routing=none,routing_path} to
     * compare.
     */
    @Param({ "none" })
    private String routing;

    private static final Recycler<BytesRef> RECYCLER = new BytesRefRecycler(new PageCacheRecycler(Settings.EMPTY));

    private BytesReference[] docs;
    /** Per mapping, {@code null} when {@link #routing} is {@code none}. */
    private IndexRouting[] indexRoutings;
    /** Per document, {@code null} when {@link #routing} is {@code none}. */
    private IndexRequest[] requests;

    @Setup
    public void setUp() {
        BenchmarkLogging.configure();
        long threadSeed = seed + Thread.currentThread().threadId();
        Random random = new Random(threadSeed);
        docs = new BytesReference[docCount];
        int minLen = Integer.MAX_VALUE, maxLen = 0;
        long totalLen = 0;
        for (int i = 0; i < docCount; i++) {
            byte[] raw = applyMapping(generateDoc(random, shape, i, escapePercent), i % mappingCount).getBytes(UTF_8);
            docs[i] = new BytesArray(raw);
            minLen = Math.min(minLen, raw.length);
            maxLen = Math.max(maxLen, raw.length);
            totalLen += raw.length;
        }
        switch (routing) {
            case "none" -> {
                indexRoutings = null;
                requests = null;
            }
            case "routing_path" -> setUpRoutingPath();
            default -> throw new IllegalArgumentException("unknown routing: " + routing);
        }

        printSetupSummary(minLen, totalLen / docCount, maxLen);
    }

    /**
     * One index per mapping, routed on a string field that every document of the shape has, renamed for the mapping as
     * {@link #applyMapping} renames it; and a request per document.
     */
    private void setUpRoutingPath() {
        String[] keys = switch (shape) {
            case "analytics" -> new String[] { "UserID" };
            case "otel_nested" -> new String[] { "resource", "service.name" };
            case "small_sparse" -> new String[] { "type" };
            case "arrays", "objects_in_arrays" -> new String[] { "service" };
            default -> throw new IllegalArgumentException("unknown shape: " + shape);
        };
        indexRoutings = new IndexRouting[mappingCount];
        for (int m = 0; m < mappingCount; m++) {
            String suffix = m == 0 ? "" : "_m" + m;
            String path = Arrays.stream(keys).map(key -> key + suffix).collect(Collectors.joining("."));
            Settings settings = Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, shardCount)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB)
                .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), path)
                .build();
            indexRoutings[m] = IndexRouting.fromIndexMetadata(IndexMetadata.builder(indexName(m)).settings(settings).build());
        }
        requests = new IndexRequest[docCount];
        for (int i = 0; i < docCount; i++) {
            requests[i] = new IndexRequest(indexName(i % mappingCount)).source(docs[i], XContentType.JSON);
        }
    }

    private static String indexName(int mapping) {
        return "bench-" + mapping;
    }

    @SuppressForbidden(
        reason = "setup summary for the benchmark run; nativeStage1 tells the reader whether simdjson was actually exercised"
    )
    private void printSetupSummary(int minLen, long avgLen, int maxLen) {
        System.out.printf(
            Locale.ROOT,
            "[setup] thread=%s shape=%s routing=%s docCount=%d shardCount=%d mappingCount=%d docSize min=%d avg=%d max=%d "
                + "nativeStage1=%s maxSimdDocBytes=%d%n",
            Thread.currentThread().getName(),
            shape,
            routing,
            docCount,
            shardCount,
            mappingCount,
            minLen,
            avgLen,
            maxLen,
            SimdJsonSupport.isSupported(),
            SimdJsonParserPool.getDefault().maxDocumentBytes()
        );
    }

    @Benchmark
    public int jacksonEncode() throws IOException {
        return encodeBulk(false);
    }

    @Benchmark
    public int simdJsonEncode() throws IOException {
        return encodeBulk(true);
    }

    /**
     * Encodes one bulk, mirroring {@code BulkBatchEncoders}: one encoder per concrete index, rows
     * routed to that index's shard partitions, then every partition built during
     * {@code finalizeBatches}, and finally every encoder closed.
     */
    private int encodeBulk(boolean allowSimd) throws IOException {
        EscfEncoder[] encoders = new EscfEncoder[mappingCount];
        RoutingExtractor[] extractors = indexRoutings == null ? null : new RoutingExtractor[mappingCount];
        try {
            for (int m = 0; m < mappingCount; m++) {
                encoders[m] = new EscfEncoder(RECYCLER, allowSimd);
                if (extractors != null) {
                    extractors[m] = indexRoutings[m].newRoutingExtractor();
                }
            }

            for (int i = 0; i < docs.length; i++) {
                EscfEncoder encoder = encoders[i % mappingCount];
                if (extractors == null) {
                    encoder.parseToScratch(docs[i], XContentType.JSON, LeafSink.NO_OP);
                    encoder.commitScratchTo(i % shardCount);
                } else {
                    RoutingExtractor extractor = extractors[i % mappingCount];
                    extractor.reset();
                    encoder.parseToScratch(docs[i], XContentType.JSON, extractor);
                    encoder.commitScratchTo(extractor.computeShardId(requests[i]));
                }
            }

            int leafCount = 0;
            for (EscfEncoder encoder : encoders) {
                for (int partition = 0; partition < shardCount; partition++) {
                    // A shard that received no rows is skipped, matching finalizeBatches iterating
                    // only over shards with pending attachments.
                    if (encoder.hasPartition(partition)) {
                        try (EscfBatch batch = encoder.buildPartition(partition)) {
                            leafCount += batch.schema().leafCount();
                        }
                    }
                }
            }
            return leafCount;
        } finally {
            for (EscfEncoder encoder : encoders) {
                if (encoder != null) {
                    encoder.close();
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // Document generators (same shapes as EscfFieldResolutionBenchmark)
    // ------------------------------------------------------------------

    /**
     * Object keys, used to give each simulated index its own field names. Deliberately narrow: it
     * requires the quoted run to be a bare identifier, so a string <em>value</em> containing a
     * colon (such as a URL) cannot match.
     */
    private static final Pattern OBJECT_KEY = Pattern.compile("\"([A-Za-z_][A-Za-z0-9_.]*)\"(\\s*):");

    /**
     * Suffixes every object key so the document belongs to mapping {@code mapping}'s field name
     * set. Mapping 0 is returned untouched, so the default parameters measure the original shapes.
     *
     * <p>Asserts that the rewrite grew the document by exactly the suffix length per key, which
     * catches the regex matching something that was not a key if a shape template ever changes.
     */
    private static String applyMapping(String json, int mapping) {
        if (mapping == 0) {
            return json;
        }
        String suffix = "_m" + mapping;
        Matcher matcher = OBJECT_KEY.matcher(json);
        StringBuilder out = new StringBuilder(json.length() + 64);
        int keys = 0;
        while (matcher.find()) {
            matcher.appendReplacement(out, Matcher.quoteReplacement("\"" + matcher.group(1) + suffix + "\"" + matcher.group(2) + ":"));
            keys++;
        }
        matcher.appendTail(out);

        String renamed = out.toString();
        assert renamed.length() == json.length() + (long) keys * suffix.length()
            : "mapping rewrite altered more than object keys for shape";
        return renamed;
    }

    /**
     * Package-private so {@link Stage1IndexingBenchmark} can measure stage 1 in isolation.
     */
    static String generateDoc(Random random, String shape, int docIndex, int escapePercent) {
        String json = switch (shape) {
            case "analytics" -> AnalyticsDocs.generate(random);
            case "otel_nested" -> generateOtelNested(random);
            case "small_sparse" -> generateSmallSparse(random, docIndex);
            case "arrays" -> generateArrays(random);
            case "objects_in_arrays" -> generateObjectsInArrays(random);
            default -> throw new IllegalArgumentException("unknown shape: " + shape);
        };
        return escapePercent > 0 ? injectEscapes(json, random, escapePercent) : json;
    }

    /**
     * Rewrites {@code escapePercent} of the document's string <em>values</em> to carry a {@code \n}
     * escape, so the walker's unescaping path is exercised.
     *
     * <p>The rewrite is done as a pass over the finished document, to cover all strings produced by
     * the generators.
     *
     * <p>Keys are left alone: escaped field names are a separate concern from
     * escaped values. The escape is placed mid-value so the scan for it can terminate neither on
     * the first nor the last byte.
     */
    private static String injectEscapes(String json, Random random, int escapePercent) {
        StringBuilder out = new StringBuilder(json.length() + 16);
        int i = 0;
        while (i < json.length()) {
            char c = json.charAt(i);
            if (c != '"') {
                out.append(c);
                i++;
                continue;
            }
            int close = json.indexOf('"', i + 1);
            String content = json.substring(i + 1, close);
            int after = close + 1;
            while (after < json.length() && Character.isWhitespace(json.charAt(after))) {
                after++;
            }
            boolean isKey = after < json.length() && json.charAt(after) == ':';
            if (isKey == false && content.length() >= 2 && random.nextInt(100) < escapePercent) {
                int at = content.length() / 2;
                out.append('"').append(content, 0, at).append("\\n").append(content, at, content.length()).append('"');
            } else {
                out.append('"').append(content).append('"');
            }
            i = close + 1;
        }
        return out.toString();
    }

    private static String generateOtelNested(Random random) {
        return String.format(
            Locale.ROOT,
            """
                {
                  "@timestamp": "2025-09-23T%02d:%02d:%02dZ",
                  "resource": {
                    "service.name": "%s",
                    "service.version": "1.%d.0",
                    "host.name": "host-%d",
                    "deployment.environment": "%s"
                  },
                  "scope": {
                    "name": "%s-logger",
                    "version": "2.%d.0"
                  },
                  "severity_text": "%s",
                  "severity_number": %d,
                  "body": "%s",
                  "trace_id": "%s",
                  "span_id": "%s",
                  "trace_flags": %d,
                  "attributes": {
                    "http.method": "%s",
                    "http.status_code": %d,
                    "http.url": "https://api.example.com/%s",
                    "user.id": %d,
                    "db.system": "postgresql",
                    "db.statement": "SELECT * FROM %s WHERE id = %d"
                  }
                }""",
            random.nextInt(24),
            random.nextInt(60),
            random.nextInt(60),
            randomService(random),
            random.nextInt(10),
            random.nextInt(100),
            randomEnv(random),
            randomService(random),
            random.nextInt(5),
            randomSeverity(random),
            random.nextInt(25),
            randomMessage(random),
            randomHex(random, 32),
            randomHex(random, 16),
            random.nextInt(2),
            randomMethod(random),
            random.nextInt(599) + 100,
            randomWord(random),
            random.nextLong(),
            randomWord(random),
            random.nextInt(10000)
        );
    }

    private static String generateSmallSparse(Random random, int docIndex) {
        return switch (docIndex % 3) {
            case 0 -> String.format(
                Locale.ROOT,
                """
                    {"type":"A","id":%d,"ts":%d,"val":%.4f,"label":"%s","active":%b,"count":%d}""",
                random.nextLong(),
                random.nextLong(),
                random.nextDouble(),
                randomWord(random),
                random.nextBoolean(),
                random.nextInt(10000)
            );
            case 1 -> String.format(
                Locale.ROOT,
                """
                    {"type":"B","uid":"%s","score":%.3f,"tags":%d,"region":"%s","retries":%d}""",
                randomWord(random),
                random.nextDouble() * 100,
                random.nextInt(50),
                randomWord(random),
                random.nextInt(5)
            );
            default -> String.format(
                Locale.ROOT,
                """
                    {"type":"C","key":%d,"name":"%s","bytes":%d,"ok":%b,"lat":%.2f,"code":%d}""",
                random.nextLong(),
                randomWord(random),
                random.nextLong(),
                random.nextBoolean(),
                random.nextDouble() * 1000,
                random.nextInt(600)
            );
        };
    }

    /**
     * An observability-style document whose fields are mostly arrays of varying length, one per array path of the
     * encoder: string arrays without escapes (at the top level and inside an object), string arrays with {@code \/} and
     * {@code \"} escapes, integer and floating-point arrays, an array of objects, and a mixed-type array.
     */
    private static String generateArrays(Random random) {
        StringBuilder sb = new StringBuilder(1024);
        sb.append(
            String.format(
                Locale.ROOT,
                "{\"@timestamp\":\"2025-09-23T%02d:%02d:%02dZ\",\"service\":\"%s\"",
                random.nextInt(24),
                random.nextInt(60),
                random.nextInt(60),
                randomService(random)
            )
        );
        appendArrayField(sb, "tags", 1 + random.nextInt(6), random, r -> quoted(randomWord(r)));
        sb.append(",\"event\":{\"outcome\":\"success\"");
        appendArrayField(sb, "category", 1 + random.nextInt(3), random, r -> quoted(randomWord(r)));
        sb.append('}');
        appendArrayField(
            sb,
            "files",
            1 + random.nextInt(4),
            random,
            r -> quoted("\\/var\\/log\\/" + randomService(r) + "\\/" + randomWord(r) + ".log")
        );
        appendArrayField(
            sb,
            "messages",
            1 + random.nextInt(3),
            random,
            r -> r.nextBoolean() ? quoted(randomMessage(r)) : quoted("said \\\"" + randomWord(r) + "\\\"")
        );
        sb.append(",\"related\":{\"service\":\"").append(randomService(random)).append('"');
        appendArrayField(
            sb,
            "ip",
            1 + random.nextInt(4),
            random,
            r -> quoted("10." + r.nextInt(256) + "." + r.nextInt(256) + "." + r.nextInt(256))
        );
        sb.append('}');
        appendArrayField(sb, "ports", 1 + random.nextInt(5), random, r -> Integer.toString(1024 + r.nextInt(64512)));
        appendArrayField(sb, "latency_ms", 1 + random.nextInt(5), random, r -> String.format(Locale.ROOT, "%.3f", r.nextDouble() * 1000));
        appendArrayField(
            sb,
            "spans",
            1 + random.nextInt(4),
            random,
            r -> String.format(
                Locale.ROOT,
                "{\"name\":\"%s\",\"duration_us\":%d,\"ok\":%b}",
                randomWord(r),
                r.nextInt(100_000),
                r.nextBoolean()
            )
        );
        sb.append(
            String.format(Locale.ROOT, ",\"attributes\":[\"%s\",%d,%b]", randomWord(random), random.nextInt(1000), random.nextBoolean())
        );
        return sb.append('}').toString();
    }

    /**
     * An event-style document whose string values are mostly in objects inside arrays, which the encoder serializes on
     * their own: flat objects, objects nested in them, and string values with {@code \/} and {@code \"} escapes and without.
     */
    private static String generateObjectsInArrays(Random random) {
        StringBuilder sb = new StringBuilder(2048);
        sb.append(
            String.format(
                Locale.ROOT,
                "{\"@timestamp\":\"2025-09-23T%02d:%02d:%02dZ\",\"service\":\"%s\"",
                random.nextInt(24),
                random.nextInt(60),
                random.nextInt(60),
                randomService(random)
            )
        );
        appendArrayField(
            sb,
            "events",
            2 + random.nextInt(6),
            random,
            r -> String.format(
                Locale.ROOT,
                "{\"name\":\"%s\",\"level\":\"%s\",\"message\":%s,\"duration_ms\":%d,\"attributes\":{\"user\":\"%s\",\"path\":\"%s\"}}",
                randomWord(r),
                randomSeverity(r),
                r.nextBoolean() ? quoted(randomMessage(r)) : quoted("said \\\"" + randomWord(r) + "\\\""),
                r.nextInt(10_000),
                randomWord(r),
                "\\/api\\/" + randomWord(r) + "\\/" + randomWord(r)
            )
        );
        appendArrayField(
            sb,
            "resources",
            1 + random.nextInt(4),
            random,
            r -> String.format(
                Locale.ROOT,
                "{\"kind\":\"%s\",\"name\":\"%s-%s\",\"namespace\":\"%s\",\"labels\":{\"app\":\"%s\",\"env\":\"%s\"}}",
                randomWord(r),
                randomService(r),
                randomHex(r, 8),
                randomEnv(r),
                randomService(r),
                randomEnv(r)
            )
        );
        return sb.append('}').toString();
    }

    private static void appendArrayField(StringBuilder sb, String name, int count, Random random, Function<Random, String> element) {
        sb.append(",\"").append(name).append("\":[");
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(element.apply(random));
        }
        sb.append(']');
    }

    private static String quoted(String value) {
        return '"' + value + '"';
    }

    // ------------------------------------------------------------------
    // Value generators
    // ------------------------------------------------------------------

    private static final String[] WORDS = {
        "alpha",
        "bravo",
        "charlie",
        "delta",
        "echo",
        "foxtrot",
        "golf",
        "hotel",
        "india",
        "juliet",
        "kilo",
        "lima",
        "mike",
        "november",
        "oscar",
        "papa" };
    private static final String[] SERVICES = { "frontend", "backend", "gateway", "worker", "scheduler" };
    private static final String[] ENVS = { "prod", "staging", "dev", "qa" };
    private static final String[] SEVERITIES = { "TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL" };
    private static final String[] MESSAGES = {
        "Request processed",
        "Connection timeout",
        "Failed to place order",
        "Slow query detected",
        "Cache miss",
        "Auth succeeded" };
    private static final String[] METHODS = { "GET", "POST", "PUT", "DELETE", "PATCH" };

    private static String randomWord(Random r) {
        return WORDS[r.nextInt(WORDS.length)];
    }

    private static String randomService(Random r) {
        return SERVICES[r.nextInt(SERVICES.length)];
    }

    private static String randomEnv(Random r) {
        return ENVS[r.nextInt(ENVS.length)];
    }

    private static String randomSeverity(Random r) {
        return SEVERITIES[r.nextInt(SEVERITIES.length)];
    }

    private static String randomMessage(Random r) {
        return MESSAGES[r.nextInt(MESSAGES.length)];
    }

    private static String randomMethod(Random r) {
        return METHODS[r.nextInt(METHODS.length)];
    }

    private static String randomHex(Random r, int digits) {
        StringBuilder sb = new StringBuilder(digits);
        for (int i = 0; i < digits; i++) {
            sb.append(HEX_CHARS[r.nextInt(16)]);
        }
        return sb.toString();
    }

    private static final char[] HEX_CHARS = "0123456789abcdef".toCharArray();
}
