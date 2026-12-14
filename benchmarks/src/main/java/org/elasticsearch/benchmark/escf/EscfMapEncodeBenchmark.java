/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.escf;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.io.InputStream;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Measures what it costs to get a document that an ingest pipeline has finished with into an ESCF batch.
 *
 * <p>A pipeline leaves a document as a {@code Map}. Today the ingest service serializes that map to x-content
 * bytes, and the coordinating node later parses those bytes into the batch. The alternative is to walk the map
 * straight into the batch with {@link EscfEncoder#encodeToScratch(Map)}. That saves the serialization, but the
 * map walk chases the objects of the map and encodes each string, while the bytes can take the simdjson walk, so
 * it is not a given that it is cheaper. The methods separate the pieces:
 * <ul>
 *   <li>{@code mapToBytes}: the serialization alone, as {@code IndexSource#source(Map, XContentType, boolean)}
 *       does it.</li>
 *   <li>{@code bytesToEscfSimd}, {@code bytesToEscfJackson}: the parse of already serialized bytes alone, with
 *       either walk.</li>
 *   <li>{@code mapToBytesToEscfSimd}, {@code mapToBytesToEscfJackson}: both, which is what a document that ran a
 *       pipeline pays today.</li>
 *   <li>{@code mapToEscf}: the map walked straight into the batch.</li>
 * </ul>
 *
 * <p>The ingest service serializes the map in the content type of the request, and only JSON has the simdjson walk. The
 * methods that end in {@code Smile} and {@code Cbor} are those pieces for a request in SMILE or CBOR, which is parsed by the
 * Jackson walk. The map walk does not depend on the content type of the request, so {@code mapToEscf} stands against
 * all three. A binary format carries a {@code Float} as a float, so for the {@code flatLogIngestTypes} shape these build a
 * row that holds another double for that value than the JSON methods and the map walk do: the comparison is of the cost.
 *
 * <p>{@code shape} selects the documents: {@code flatLog} is the 100 records of {@code flat_log_batch.json}
 * (wide, shallow, string-dominated, dotted keys), {@code flatLogIngestTypes} is the same records with two values
 * that parsing JSON does not yield, as processors leave them: a {@code ZonedDateTime} and a {@code Float}.
 * {@code nestedStats} is {@code monitor_node_stats.json}
 * (nested, numeric-heavy). The maps are parsed from the JSON as the ingest service parses a source, so they
 * hold what a pipeline holds when it changes nothing.
 *
 * <p>The score is per document: an invocation encodes {@value #DOCS} documents into one batch. Pages come from
 * a real {@link PageCacheRecycler}, as in the indexing path, so {@code gc.alloc.rate.norm} is the garbage a
 * document leaves behind rather than the pages of the batch.
 *
 * <h2>Ready to run</h2>
 *
 * <pre>{@code
 * # Time and allocation per document, every method and shape
 * ./gradlew :benchmarks:run --args="EscfMapEncodeBenchmark -prof gc"
 *
 * # Quick smoke
 * ./gradlew :benchmarks:run --args="EscfMapEncodeBenchmark -wi 1 -i 1 -f 1 -w 1 -r 1"
 * }</pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 3, jvmArgsPrepend = { "-Xms2g", "-Xmx2g", "-Xmn512m" })
@State(Scope.Thread)
public class EscfMapEncodeBenchmark {

    static {
        // The encoder logs; without a logger provider its class fails to initialize in the fork.
        BenchmarkLogging.configure();
    }

    static final int DOCS = 1000;

    private static final String RESOURCES = "/org/elasticsearch/benchmark/xcontent/";

    @Param({ "flatLog", "flatLogIngestTypes", "nestedStats" })
    public String shape;

    private Recycler<BytesRef> recycler;
    private List<Map<String, Object>> maps;
    private BytesReference[] bytes;
    private BytesReference[] smileBytes;
    private BytesReference[] cborBytes;

    @Setup(Level.Trial)
    public void setUp() throws IOException {
        if (EscfEncoder.isSimdEnabled() == false) {
            // The encoder would quietly take the Jackson walk and the simd methods would report it as simdjson.
            throw new IllegalStateException("the simdjson walk is not available in this JVM, run through :benchmarks:run");
        }
        recycler = new BytesRefRecycler(new PageCacheRecycler(Settings.EMPTY));

        List<Map<String, Object>> distinct = switch (shape) {
            case "flatLog" -> {
                @SuppressWarnings("unchecked") // the file is an object with one array of objects
                List<Map<String, Object>> records = (List<Map<String, Object>>) parse(resource("flat_log_batch.json")).get("records");
                yield records;
            }
            case "flatLogIngestTypes" -> {
                @SuppressWarnings("unchecked") // the file is an object with one array of objects
                List<Map<String, Object>> records = (List<Map<String, Object>>) parse(resource("flat_log_batch.json")).get("records");
                List<Map<String, Object>> processed = new ArrayList<>(records.size());
                ZonedDateTime ingested = ZonedDateTime.of(2026, 8, 12, 9, 14, 4, 117000000, ZoneOffset.UTC);
                for (Map<String, Object> record : records) {
                    Map<String, Object> copy = new HashMap<>(record);
                    copy.put("event.ingested", ingested);
                    copy.put("http.response.time", ((Number) record.get("event.duration")).intValue() / 1000 / 1000f);
                    processed.add(copy);
                }
                yield processed;
            }
            case "nestedStats" -> List.of(parse(resource("monitor_node_stats.json")));
            default -> throw new IllegalArgumentException("unknown shape [" + shape + "]");
        };
        maps = new ArrayList<>(DOCS);
        bytes = new BytesReference[DOCS];
        smileBytes = new BytesReference[DOCS];
        cborBytes = new BytesReference[DOCS];
        for (int doc = 0; doc < DOCS; doc++) {
            Map<String, Object> map = distinct.get(doc % distinct.size());
            maps.add(map);
            bytes[doc] = serialize(map, XContentType.JSON);
            smileBytes[doc] = serialize(map, XContentType.SMILE);
            cborBytes[doc] = serialize(map, XContentType.CBOR);
        }
        checkSameRows();
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void mapToBytes(Blackhole bh) throws IOException {
        mapToBytes(XContentType.JSON, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void mapToBytesSmile(Blackhole bh) throws IOException {
        mapToBytes(XContentType.SMILE, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void mapToBytesCbor(Blackhole bh) throws IOException {
        mapToBytes(XContentType.CBOR, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void bytesToEscfSimd(Blackhole bh) throws IOException {
        bytesToEscf(bytes, XContentType.JSON, true, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void bytesToEscfJackson(Blackhole bh) throws IOException {
        bytesToEscf(bytes, XContentType.JSON, false, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void bytesToEscfSmile(Blackhole bh) throws IOException {
        bytesToEscf(smileBytes, XContentType.SMILE, false, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void bytesToEscfCbor(Blackhole bh) throws IOException {
        bytesToEscf(cborBytes, XContentType.CBOR, false, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void mapToBytesToEscfSimd(Blackhole bh) throws IOException {
        mapToBytesToEscf(XContentType.JSON, true, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void mapToBytesToEscfJackson(Blackhole bh) throws IOException {
        mapToBytesToEscf(XContentType.JSON, false, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void mapToBytesToEscfSmile(Blackhole bh) throws IOException {
        mapToBytesToEscf(XContentType.SMILE, false, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void mapToBytesToEscfCbor(Blackhole bh) throws IOException {
        mapToBytesToEscf(XContentType.CBOR, false, bh);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void mapToEscf(Blackhole bh) throws IOException {
        try (EscfEncoder encoder = new EscfEncoder(recycler, false)) {
            for (Map<String, Object> map : maps) {
                encoder.encodeToScratch(map);
                encoder.commitScratchTo(0);
            }
            try (EscfBatch batch = encoder.buildPartition(0)) {
                bh.consume(batch);
            }
        }
    }

    private void mapToBytes(XContentType contentType, Blackhole bh) throws IOException {
        for (Map<String, Object> map : maps) {
            bh.consume(serialize(map, contentType));
        }
    }

    private void bytesToEscf(BytesReference[] docs, XContentType contentType, boolean allowSimd, Blackhole bh) throws IOException {
        try (EscfEncoder encoder = new EscfEncoder(recycler, allowSimd)) {
            for (BytesReference doc : docs) {
                encoder.addDocument(doc, contentType, 0);
            }
            try (EscfBatch batch = encoder.buildPartition(0)) {
                bh.consume(batch);
            }
        }
    }

    private void mapToBytesToEscf(XContentType contentType, boolean allowSimd, Blackhole bh) throws IOException {
        try (EscfEncoder encoder = new EscfEncoder(recycler, allowSimd)) {
            for (Map<String, Object> map : maps) {
                encoder.addDocument(serialize(map, contentType), contentType, 0);
            }
            try (EscfBatch batch = encoder.buildPartition(0)) {
                bh.consume(batch);
            }
        }
    }

    /** Serializes a map as the ingest service does once the pipelines of a document are done. */
    private static BytesReference serialize(Map<String, Object> map, XContentType contentType) throws IOException {
        XContentBuilder builder = XContentFactory.contentBuilder(contentType);
        builder.map(map, false);
        return BytesReference.bytes(builder);
    }

    /** Parses a source into a map as the ingest service does before the pipelines of a document run. */
    private static Map<String, Object> parse(BytesReference source) {
        return XContentHelper.parseToType(XContentParser::map, source, XContentType.JSON, XContentParserConfiguration.EMPTY).v2();
    }

    private static BytesReference resource(String name) throws IOException {
        try (InputStream in = EscfMapEncodeBenchmark.class.getResourceAsStream(RESOURCES + name)) {
            if (in == null) {
                throw new IllegalStateException("resource [" + name + "] not found");
            }
            return new BytesArray(in.readAllBytes());
        }
    }

    /** Fails the trial when the walks disagree on the shape of the batch, which would make their scores incomparable. */
    private void checkSameRows() throws IOException {
        try (EscfEncoder fromMaps = new EscfEncoder(recycler, false); EscfEncoder fromBytes = new EscfEncoder(recycler, true)) {
            for (int doc = 0; doc < DOCS; doc++) {
                fromMaps.encodeToScratch(maps.get(doc));
                fromMaps.commitScratchTo(0);
                fromBytes.addDocument(bytes[doc], XContentType.JSON, 0);
            }
            try (EscfBatch mapBatch = fromMaps.buildPartition(0); EscfBatch bytesBatch = fromBytes.buildPartition(0)) {
                if (mapBatch.docCount() != bytesBatch.docCount() || mapBatch.schema().leafCount() != bytesBatch.schema().leafCount()) {
                    throw new IllegalStateException(
                        "the map walk built "
                            + mapBatch.docCount()
                            + " rows of "
                            + mapBatch.schema().leafCount()
                            + " columns, the bytes walk "
                            + bytesBatch.docCount()
                            + " rows of "
                            + bytesBatch.schema().leafCount()
                    );
                }
            }
        }
    }
}
