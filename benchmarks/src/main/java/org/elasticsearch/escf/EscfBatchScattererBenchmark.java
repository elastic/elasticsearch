/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.transport.BytesRefRecycler;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Measures {@link EscfBatchScatterer#scatter}, which splits the batch of a bulk request into one batch per target shard, so that
 * changes to how it reads the source columns can be compared by running it on each version.
 *
 * <p>The source batch is encoded from JSON documents by {@link EscfEncoder}, as on the coordinating node, so its columns have the
 * layout the scatterer sees in production. {@code kind} selects the one field every document holds:
 * <ul>
 *     <li>{@code long}, {@code bool}, {@code string}: a scalar column of that kind.</li>
 *     <li>{@code double}: amounts with two decimals, one in ten spelled with a trailing zero ({@code 19.90}), so the column carries
 *     stored spellings that the scatterer copies along.</li>
 *     <li>{@code union}: longs, strings, booleans and explicit nulls, which make a UNION column.</li>
 *     <li>{@code longArray}, {@code doubleArray}: arrays of up to four elements, the doubles spelled as in {@code double}.</li>
 *     <li>{@code floatArray}: arrays of float-exact values at a float element path, which keeps them in a 4-byte FLOAT child.</li>
 *     <li>{@code mixed}: every field above in every document, so the scatterer's code sees every column kind within an
 *     invocation, as it does on a node indexing documents of varied shapes.</li>
 * </ul>
 * {@code density} {@code sparse} drops each field from about half the documents, so the columns have absent rows.
 *
 * <p>A column view caches state on first use, such as the pages its cursors walk. Production scatters every batch once, so each
 * invocation scatters fresh views over the same encoded data, built before the timed region, rather than the views the previous
 * invocation warmed up.
 *
 * <p>The score is per document: an invocation scatters {@value #DOCS} documents into {@code partitions} batches, chosen at random
 * per document, and closes them. Pages come from a real {@link PageCacheRecycler}, so {@code gc.alloc.rate.norm} is the garbage a
 * document leaves behind rather than the pages of the partitions.
 *
 * <h2>Ready to run</h2>
 *
 * <pre>{@code
 * cd benchmarks
 * ../gradlew run --args="org.elasticsearch.escf.EscfBatchScattererBenchmark -prof gc" | tee /tmp/bench/escf_scatterer
 *
 * # One kind
 * ../gradlew run --args="org.elasticsearch.escf.EscfBatchScattererBenchmark -p kind=double -p density=sparse"
 *
 * # Quick smoke
 * ../gradlew run --args="org.elasticsearch.escf.EscfBatchScattererBenchmark -wi 1 -i 1 -f 1 -w 1 -r 1 -p kind=mixed"
 * }</pre>
 *
 * <p>When comparing two versions, compare the same cell across 3 or more forks of each, interleaved if the difference is small.
 */
@BenchmarkMode(Mode.AverageTime)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(3)
public class EscfBatchScattererBenchmark {

    static {
        // The encoder logs; without a logger provider its class fails to initialize in the fork.
        BenchmarkLogging.configure();
    }

    static final int DOCS = 8192;

    private static final List<String> FIELDS = List.of(
        "long",
        "double",
        "bool",
        "string",
        "union",
        "longArray",
        "doubleArray",
        "floatArray"
    );

    @Param({ "long", "double", "bool", "string", "union", "longArray", "doubleArray", "floatArray", "mixed" })
    public String kind;

    /** {@code dense}: every document has the field. {@code sparse}: about half the documents do not. */
    @Param({ "dense", "sparse" })
    public String density;

    @Param({ "4" })
    public int partitions;

    private Recycler<BytesRef> recycler;
    private EscfBatch encoded;
    private EscfColumnData[] columnData;
    private EscfBatch source;
    private int[] partitionIds;

    @Setup(Level.Trial)
    public void setUp() throws IOException {
        recycler = new BytesRefRecycler(new PageCacheRecycler(Settings.EMPTY));
        final List<String> fields = kind.equals("mixed") ? FIELDS : List.of(kind);
        final boolean sparse = density.equals("sparse");
        final Random random = new Random(42);
        try (EscfEncoder encoder = new EscfEncoder(recycler, true, Set.of("floatArray"), true)) {
            for (int doc = 0; doc < DOCS; doc++) {
                encoder.addDocument(new BytesArray(json(fields, sparse, doc, random)), XContentType.JSON, 0);
            }
            encoded = encoder.buildPartition(0);
        }
        columnData = new EscfColumnData[encoded.columnCount()];
        for (int c = 0; c < columnData.length; c++) {
            columnData[c] = encoded.column(c).columnData();
        }
        partitionIds = new int[DOCS];
        for (int doc = 0; doc < DOCS; doc++) {
            partitionIds[doc] = random.nextInt(partitions);
        }
        freshViews();
        selfTest();
    }

    /** Wraps the encoded data in new column views, which {@link #encoded} keeps owning. */
    @Setup(Level.Invocation)
    public void freshViews() {
        source = new EscfBatch(encoded.schema(), DOCS, columnData, Releasables.wrap());
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        encoded.close();
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void scatter(Blackhole bh) {
        try (EscfBatchScatterer scatterer = new EscfBatchScatterer(recycler)) {
            final EscfBatch[] parts = scatterer.scatter(source, partitionIds, partitions);
            bh.consume(parts);
            Releasables.close(parts);
        }
    }

    /** One document: the given fields, each dropped at random when {@code sparse}, except in the first document. */
    private static byte[] json(List<String> fields, boolean sparse, int doc, Random random) {
        final StringBuilder json = new StringBuilder("{");
        for (String field : fields) {
            // the first document holds every field, so that a sparse column still settles on its kind
            if (sparse && doc > 0 && random.nextBoolean()) {
                continue;
            }
            if (json.length() > 1) {
                json.append(',');
            }
            json.append('"').append(field).append("\":");
            switch (field) {
                case "long" -> json.append(random.nextLong());
                case "double" -> json.append(amount(random));
                case "bool" -> json.append(random.nextBoolean());
                case "string" -> json.append('"').append(string(random)).append('"');
                case "union" -> {
                    switch (random.nextInt(4)) {
                        case 0 -> json.append(random.nextLong());
                        case 1 -> json.append('"').append(string(random)).append('"');
                        case 2 -> json.append(random.nextBoolean());
                        case 3 -> json.append("null");
                        default -> throw new AssertionError("unreachable");
                    }
                }
                case "longArray" -> array(json, random, () -> Long.toString(random.nextLong()));
                case "doubleArray" -> array(json, random, () -> amount(random));
                // quarters are exact in a float
                case "floatArray" -> array(json, random, () -> Double.toString(random.nextInt(100_000) / 4.0));
                default -> throw new IllegalArgumentException("unknown field [" + field + "]");
            }
        }
        return json.append('}').toString().getBytes(StandardCharsets.UTF_8);
    }

    private static void array(StringBuilder json, Random random, Supplier<String> element) {
        json.append('[');
        final int length = 1 + random.nextInt(4);
        for (int e = 0; e < length; e++) {
            if (e > 0) {
                json.append(',');
            }
            json.append(element.get());
        }
        json.append(']');
    }

    /** An amount with two decimals; one in ten ends in a zero, which the encoder stores the spelling of. */
    private static String amount(Random random) {
        final int cents = random.nextInt(100_000);
        return cents / 100 + "." + cents % 100 / 10 + cents % 10;
    }

    /** A lowercase ASCII string of up to 15 characters. */
    private static String string(Random random) {
        final char[] chars = new char[random.nextInt(16)];
        for (int i = 0; i < chars.length; i++) {
            chars[i] = (char) ('a' + random.nextInt(26));
        }
        return new String(chars);
    }

    /** Fails the trial when the columns are not of the kinds the parameters promise, or the scatter loses rows. */
    private void selfTest() {
        final List<String> fields = kind.equals("mixed") ? FIELDS : List.of(kind);
        if (source.columnCount() != fields.size()) {
            throw new IllegalStateException("expected " + fields.size() + " columns but got " + source.columnCount());
        }
        for (int c = 0; c < source.columnCount(); c++) {
            final String field = source.schema().getFullPath(c);
            final String actual = describe(source.column(c));
            final String expected = switch (field) {
                case "long" -> "LONG";
                case "double" -> "DOUBLE";
                case "bool" -> "BOOL";
                case "string" -> "STRING";
                case "union" -> "UNION";
                case "longArray" -> "ARRAY<LONG>";
                case "doubleArray" -> "ARRAY<DOUBLE>";
                case "floatArray" -> "ARRAY<FLOAT>";
                default -> throw new IllegalStateException("unexpected column [" + field + "]");
            };
            if (expected.equals(actual) == false) {
                throw new IllegalStateException("column [" + field + "] is " + actual + ", expected " + expected);
            }
        }
        try (EscfBatchScatterer scatterer = new EscfBatchScatterer(recycler)) {
            final EscfBatch[] parts = scatterer.scatter(source, partitionIds, partitions);
            try {
                int docs = 0;
                for (EscfBatch part : parts) {
                    docs += part == null ? 0 : part.docCount();
                }
                if (docs != DOCS) {
                    throw new IllegalStateException("scattered " + docs + " of " + DOCS + " documents");
                }
            } finally {
                Releasables.close(parts);
            }
        }
    }

    private static String describe(EscfColumn column) {
        final String kind = EscfColumnKind.name(column.kind());
        return column instanceof EscfArrayColumn array ? kind + "<" + EscfColumnKind.name(array.child().kind()) + ">" : kind;
    }
}
