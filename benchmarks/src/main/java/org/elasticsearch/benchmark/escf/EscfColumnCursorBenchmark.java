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
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnCursor;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.XContentString;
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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Measures reading an ESCF column through an {@link EscfColumnCursor}, per row, so that variants of the cursor implementation can
 * be compared by running the same benchmark on each, and the cursor against the row getters of {@link EscfColumn} it replaces.
 *
 * <p>The cursor sits on hot paths, so what matters is whether the JIT inlines its calls, and that depends on the type profiles
 * the JVM has collected. A benchmark that only ever sees one column kind has clean profiles and inlines everything, which a node
 * reading columns of every kind will not. {@code profile} sets up the profiles before measuring:
 * <ul>
 *     <li>{@code clean}: no other column kind is read, the best case.</li>
 *     <li>{@code shared}: every cursor and column method is first called with every column kind from code other than the
 *     benchmark's, which pollutes the profiles inside the cursor and column classes (the virtual calls a {@code final}
 *     template method makes, say) but leaves the benchmark's own call sites seeing a single kind. This is a caller that
 *     handles one kind on a node where other code reads all of them.</li>
 *     <li>{@code all}: the measured loops themselves are first run on every column kind, so their call sites see every
 *     cursor class too, as generic code that handles any column does.</li>
 * </ul>
 * Each fork is a fresh JVM, so the profile of one trial does not leak into another.
 *
 * <p>The loops:
 * <ul>
 *     <li>{@code iteratePresent}: moves to every present row and reads nothing, the cost of the walk alone.</li>
 *     <li>{@code typeBytes}: the type of every row.</li>
 *     <li>{@code readValues}: the value of every row, through a switch on its type inside the loop, as generic code reads.</li>
 *     <li>{@code readValuesByKind}: the same values, through a switch on the column kind outside the loop and one loop per kind,
 *     as code specialized per kind reads. A union column has no single type, so it takes the generic loop.</li>
 *     <li>{@code sizes}: {@link EscfColumnCursor#sizeInBytes()} of every row.</li>
 * </ul>
 * The {@code rowGetters} counterparts read the same through the row getters, while those exist.
 *
 * <p>Scores are per row. Every loop returns a checksum of what it read, which the self-test compares between the cursor and the
 * row getters.
 *
 * <h2>Ready to run</h2>
 *
 * <pre>{@code
 * # Full matrix
 * ./gradlew -p benchmarks run --args 'EscfColumnCursorBenchmark'
 *
 * # Does the type byte dispatch inline with polluted profiles?
 * ./gradlew -p benchmarks run --args 'EscfColumnCursorBenchmark.typeBytes -p kind=long,string -p profile=clean,shared,all'
 *
 * # Cursor against the row getters
 * ./gradlew -p benchmarks run --args 'EscfColumnCursorBenchmark.readValues -p profile=shared'
 *
 * # Allocation, for cursors that are not scalar replaced
 * ./gradlew -p benchmarks run --args 'EscfColumnCursorBenchmark.readValues$ -prof gc -p profile=all'
 *
 * # Inlining decisions
 * ./gradlew -p benchmarks run --args 'EscfColumnCursorBenchmark.typeBytes$ -p kind=long -p profile=shared -f 1
 *     -jvmArgsAppend -XX:+UnlockDiagnosticVMOptions -jvmArgsAppend -XX:+PrintInlining'
 *
 * # Quick smoke
 * ./gradlew -p benchmarks run --args 'EscfColumnCursorBenchmark -wi 1 -i 1 -f 1 -w 1 -r 1 -p kind=long -p density=dense'
 * }</pre>
 *
 * <p>When comparing two variants, compare the same cell across 3 or more forks of each, interleaved if the difference is small.
 */
@BenchmarkMode(Mode.AverageTime)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(3)
public class EscfColumnCursorBenchmark {

    static final int ROWS = 4096;

    /** The column kinds to read: a scalar of each kind, a union of scalars and an array of longs. */
    static final List<String> KINDS = List.of("long", "double", "bool", "string", "union", "longArray");
    static final List<String> DENSITIES = List.of("dense", "sparse");

    /**
     * The polluting columns are small and read in turn, many times over, so that every kind reaches each call site within its
     * first few hundred calls. The profiles stop recording once C2 compiles the code calling them, which reading one big column
     * after the other would let happen before the later kinds were seen, leaving the profiles cleaner than intended.
     */
    private static final int POLLUTION_ROWS = 64;
    private static final int POLLUTION_PASSES = 3000;

    @Param({ "long", "double", "bool", "string", "union", "longArray" })
    public String kind;

    /** {@code dense}: every row has a value. {@code sparse}: about half the rows are absent. */
    @Param({ "dense", "sparse" })
    public String density;

    @Param({ "clean", "shared", "all" })
    public String profile;

    private EscfColumn column;

    @Setup(Level.Trial)
    public void setup() {
        column = buildColumn(kind, density.equals("sparse"), 42, ROWS);
        switch (profile) {
            case "clean" -> {
            }
            case "shared" -> polluteShared();
            case "all" -> {
                polluteShared();
                polluteLoops();
            }
            default -> throw new IllegalArgumentException("unknown profile [" + profile + "]");
        }
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest(column);
        }
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long iteratePresent() {
        return iteratePresent(column.cursor());
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long iteratePresentRowGetters() {
        return iteratePresent(column);
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long typeBytes() {
        return typeBytes(column.cursor());
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long typeBytesRowGetters() {
        return typeBytes(column);
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long readValues() {
        return readValues(column.cursor());
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long readValuesRowGetters() {
        return readValues(column);
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long readValuesByKind() {
        return readValuesByKind(column.kind(), column.cursor());
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long readValuesByKindRowGetters() {
        return readValuesByKind(column);
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long sizes() {
        return sizes(column.cursor());
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long sizesRowGetters() {
        return sizes(column);
    }

    static long iteratePresent(EscfColumnCursor rows) {
        long sum = 0;
        while (rows.nextPresent()) {
            sum += rows.row();
        }
        return sum;
    }

    static long iteratePresent(EscfColumn column) {
        long sum = 0;
        for (int row = 0; row < column.docCount(); row++) {
            if (column.isPresent(row)) {
                sum += row;
            }
        }
        return sum;
    }

    static long typeBytes(EscfColumnCursor rows) {
        long sum = 0;
        while (rows.next()) {
            sum = sum * 31 + rows.typeByte();
        }
        return sum;
    }

    static long typeBytes(EscfColumn column) {
        long sum = 0;
        for (int row = 0; row < column.docCount(); row++) {
            sum = sum * 31 + column.getTypeByte(row);
        }
        return sum;
    }

    static long readValues(EscfColumnCursor rows) {
        final BytesRef scratch = new BytesRef();
        long sum = 0;
        while (rows.next()) {
            sum = sum * 31 + switch (rows.typeByte()) {
                case SourceValueType.ABSENT -> 1;
                case SourceValueType.NULL -> 2;
                case SourceValueType.TRUE, SourceValueType.FALSE -> rows.booleanValue() ? 3 : 4;
                case SourceValueType.LONG -> rows.longValue();
                case SourceValueType.DOUBLE -> Double.doubleToRawLongBits(rows.doubleValue());
                case SourceValueType.STRING, SourceValueType.BINARY -> rows.binaryValue(scratch).length;
                case SourceValueType.FIXED_ARRAY -> sumLongs(rows.arrayValue());
                default -> throw new IllegalStateException("unexpected type [" + SourceValueType.name(rows.typeByte()) + "]");
            };
        }
        return sum;
    }

    static long readValues(EscfColumn column) {
        long sum = 0;
        for (int row = 0; row < column.docCount(); row++) {
            sum = sum * 31 + switch (column.getTypeByte(row)) {
                case SourceValueType.ABSENT -> 1;
                case SourceValueType.NULL -> 2;
                case SourceValueType.TRUE, SourceValueType.FALSE -> column.getBooleanValue(row) ? 3 : 4;
                case SourceValueType.LONG -> column.getLongValue(row);
                case SourceValueType.DOUBLE -> Double.doubleToRawLongBits(column.getDoubleValue(row));
                case SourceValueType.STRING, SourceValueType.BINARY -> column.getBinaryValue(row).length;
                case SourceValueType.FIXED_ARRAY -> sumLongs(column.getArrayValue(row));
                default -> throw new IllegalStateException("unexpected type [" + SourceValueType.name(column.getTypeByte(row)) + "]");
            };
        }
        return sum;
    }

    /**
     * {@link #readValues(EscfColumnCursor)} with the switch on the column kind hoisted out of the loop: each loop reads one kind's
     * values, so each call site only ever sees that kind's cursor. Absent rows add {@code 1}, as in the generic loop, so that the
     * checksums agree.
     *
     * <p>Each kind's loop is a method of its own, as a per-kind reader would be, so that the JIT can compile it on its own: one
     * method holding the loops of every kind, all hot after reading every kind, runs out of the JIT's inlining budget, which then
     * leaves calls in the hot loop un-inlined. The loops also must not share a name with a benchmark method, which JMH forces
     * inline whatever its size.
     */
    static long readValuesByKind(byte kind, EscfColumnCursor rows) {
        return switch (kind) {
            case EscfColumnKind.LONG -> readLongs(rows);
            case EscfColumnKind.DOUBLE -> readDoubles(rows);
            case EscfColumnKind.BOOL -> readBooleans(rows);
            case EscfColumnKind.STRING, EscfColumnKind.BINARY -> readBinaries(rows);
            case EscfColumnKind.ARRAY -> readArrays(rows);
            case EscfColumnKind.UNION -> readValues(rows);
            default -> throw new IllegalStateException("unexpected column kind [" + EscfColumnKind.name(kind) + "]");
        };
    }

    private static long readLongs(EscfColumnCursor rows) {
        long sum = 0;
        while (rows.next()) {
            sum = sum * 31 + (rows.isPresent() ? rows.longValue() : 1);
        }
        return sum;
    }

    private static long readDoubles(EscfColumnCursor rows) {
        long sum = 0;
        while (rows.next()) {
            sum = sum * 31 + (rows.isPresent() ? Double.doubleToRawLongBits(rows.doubleValue()) : 1);
        }
        return sum;
    }

    private static long readBooleans(EscfColumnCursor rows) {
        long sum = 0;
        while (rows.next()) {
            sum = sum * 31 + (rows.isPresent() ? (rows.booleanValue() ? 3 : 4) : 1);
        }
        return sum;
    }

    private static long readBinaries(EscfColumnCursor rows) {
        final BytesRef scratch = new BytesRef();
        long sum = 0;
        while (rows.next()) {
            sum = sum * 31 + (rows.isPresent() ? rows.binaryValue(scratch).length : 1);
        }
        return sum;
    }

    private static long readArrays(EscfColumnCursor rows) {
        long sum = 0;
        while (rows.next()) {
            sum = sum * 31 + (rows.isPresent() ? sumLongs(rows.arrayValue()) : 1);
        }
        return sum;
    }

    static long readValuesByKind(EscfColumn column) {
        return switch (column.kind()) {
            case EscfColumnKind.LONG -> readLongs(column);
            case EscfColumnKind.DOUBLE -> readDoubles(column);
            case EscfColumnKind.BOOL -> readBooleans(column);
            case EscfColumnKind.STRING, EscfColumnKind.BINARY -> readBinaries(column);
            case EscfColumnKind.ARRAY -> readArrays(column);
            case EscfColumnKind.UNION -> readValues(column);
            default -> throw new IllegalStateException("unexpected column kind [" + EscfColumnKind.name(column.kind()) + "]");
        };
    }

    private static long readLongs(EscfColumn column) {
        long sum = 0;
        for (int row = 0; row < column.docCount(); row++) {
            sum = sum * 31 + (column.isPresent(row) ? column.getLongValue(row) : 1);
        }
        return sum;
    }

    private static long readDoubles(EscfColumn column) {
        long sum = 0;
        for (int row = 0; row < column.docCount(); row++) {
            sum = sum * 31 + (column.isPresent(row) ? Double.doubleToRawLongBits(column.getDoubleValue(row)) : 1);
        }
        return sum;
    }

    private static long readBooleans(EscfColumn column) {
        long sum = 0;
        for (int row = 0; row < column.docCount(); row++) {
            sum = sum * 31 + (column.isPresent(row) ? (column.getBooleanValue(row) ? 3 : 4) : 1);
        }
        return sum;
    }

    private static long readBinaries(EscfColumn column) {
        long sum = 0;
        for (int row = 0; row < column.docCount(); row++) {
            sum = sum * 31 + (column.isPresent(row) ? column.getBinaryValue(row).length : 1);
        }
        return sum;
    }

    private static long readArrays(EscfColumn column) {
        long sum = 0;
        for (int row = 0; row < column.docCount(); row++) {
            sum = sum * 31 + (column.isPresent(row) ? sumLongs(column.getArrayValue(row)) : 1);
        }
        return sum;
    }

    static long sizes(EscfColumnCursor rows) {
        long sum = 0;
        while (rows.next()) {
            sum = sum * 31 + rows.sizeInBytes();
        }
        return sum;
    }

    static long sizes(EscfColumn column) {
        long sum = 0;
        for (int row = 0; row < column.docCount(); row++) {
            sum = sum * 31 + column.sizeInBytes(row);
        }
        return sum;
    }

    private static long sumLongs(ArrayReader elements) {
        long sum = 0;
        while (elements.next()) {
            sum += elements.longValue();
        }
        return sum;
    }

    /**
     * Calls every cursor and column method the loops use, with every column kind, from call sites of its own, so that only the
     * profiles inside the cursor and column classes see every kind.
     */
    private static void polluteShared() {
        final List<EscfColumn> columns = pollutingColumns();
        final BytesRef scratch = new BytesRef();
        long sink = 0;
        for (int pass = 0; pass < POLLUTION_PASSES; pass++) {
            for (EscfColumn column : columns) {
                final EscfColumnCursor rows = column.cursor();
                while (rows.next()) {
                    sink += rows.typeByte() + rows.sizeInBytes() + (rows.isNull() ? 1 : 0);
                    switch (rows.typeByte()) {
                        case SourceValueType.TRUE, SourceValueType.FALSE -> sink += rows.booleanValue() ? 1 : 0;
                        case SourceValueType.LONG -> sink += rows.longValue();
                        case SourceValueType.DOUBLE -> sink += (long) rows.doubleValue();
                        case SourceValueType.STRING, SourceValueType.BINARY -> sink += rows.binaryValue(scratch).length;
                        case SourceValueType.FIXED_ARRAY -> sink += sumLongs(rows.arrayValue());
                        default -> {
                        }
                    }
                }
                for (int row = 0; row < column.docCount(); row++) {
                    sink += column.getTypeByte(row) + column.sizeInBytes(row);
                    switch (column.getTypeByte(row)) {
                        case SourceValueType.TRUE, SourceValueType.FALSE -> sink += column.getBooleanValue(row) ? 1 : 0;
                        case SourceValueType.LONG -> sink += column.getLongValue(row);
                        case SourceValueType.DOUBLE -> sink += (long) column.getDoubleValue(row);
                        case SourceValueType.STRING, SourceValueType.BINARY -> sink += column.getBinaryValue(row).length;
                        case SourceValueType.FIXED_ARRAY -> sink += sumLongs(column.getArrayValue(row));
                        default -> {
                        }
                    }
                }
            }
        }
        consume(sink);
    }

    /** Runs the measured loops themselves on every column kind, so that their call sites see every kind too. */
    private static void polluteLoops() {
        final List<EscfColumn> columns = pollutingColumns();
        long sink = 0;
        for (int pass = 0; pass < POLLUTION_PASSES; pass++) {
            for (EscfColumn column : columns) {
                sink += iteratePresent(column.cursor()) + iteratePresent(column);
                sink += typeBytes(column.cursor()) + typeBytes(column);
                sink += readValues(column.cursor()) + readValues(column);
                sink += readValuesByKind(column.kind(), column.cursor()) + readValuesByKind(column);
                sink += sizes(column.cursor()) + sizes(column);
            }
        }
        consume(sink);
    }

    private static List<EscfColumn> pollutingColumns() {
        final List<EscfColumn> columns = new ArrayList<>();
        int seed = 0;
        for (String kind : KINDS) {
            for (String density : DENSITIES) {
                columns.add(buildColumn(kind, density.equals("sparse"), seed++, POLLUTION_ROWS));
            }
        }
        return columns;
    }

    /** Keeps the JIT from dropping the pollution loops as dead code. */
    private static volatile long pollutionSink;

    private static void consume(long sink) {
        pollutionSink = sink;
    }

    /** Checks that the cursor reads what the row getters read, and that hoisting the kind switch changes nothing. */
    static void selfTest(EscfColumn column) {
        check("iteratePresent", iteratePresent(column.cursor()), iteratePresent(column));
        check("typeBytes", typeBytes(column.cursor()), typeBytes(column));
        check("readValues", readValues(column.cursor()), readValues(column));
        check("readValuesByKind", readValuesByKind(column.kind(), column.cursor()), readValuesByKind(column));
        check("readValuesByKind against readValues", readValuesByKind(column), readValues(column));
        check("sizes", sizes(column.cursor()), sizes(column));
    }

    private static void check(String loop, long cursor, long rowGetters) {
        if (cursor != rowGetters) {
            throw new AssertionError("[" + loop + "] read [" + cursor + "] through the cursor but [" + rowGetters + "] by row");
        }
    }

    static EscfColumn buildColumn(String kind, boolean sparse, int seed, int rows) {
        final Random random = new Random(seed);
        try (EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT)) {
            for (int row = 0; row < rows; row++) {
                // the first row is always present, so that a sparse column still settles on its kind
                if (sparse && row > 0 && random.nextBoolean()) {
                    builder.addAbsent();
                    continue;
                }
                switch (kind) {
                    case "long" -> builder.addLong(random.nextLong());
                    case "double" -> builder.addDouble(random.nextDouble());
                    case "bool" -> builder.addBoolean(random.nextBoolean());
                    case "string" -> builder.addString(randomString(random, random.nextInt(16)));
                    // long enough that a good part of the values span two pages of the payload
                    case "largeString" -> builder.addString(randomString(random, 1024 + random.nextInt(3072)));
                    case "union" -> {
                        switch (random.nextInt(5)) {
                            case 0 -> builder.addLong(random.nextLong());
                            case 1 -> builder.addDouble(random.nextDouble());
                            case 2 -> builder.addBoolean(random.nextBoolean());
                            case 3 -> builder.addString(randomString(random, random.nextInt(16)));
                            case 4 -> builder.addNull();
                            default -> throw new AssertionError("unreachable");
                        }
                    }
                    case "longArray" -> {
                        final long[] values = new long[random.nextInt(5)];
                        for (int i = 0; i < values.length; i++) {
                            values[i] = random.nextLong();
                        }
                        builder.addLongArray(values, values.length);
                    }
                    default -> throw new IllegalArgumentException("unknown column kind [" + kind + "]");
                }
            }
            return EscfColumn.from(builder.finish(rows));
        }
    }

    /** A lowercase ASCII string of {@code length} characters, which is its own UTF-8 encoding. */
    private static XContentString.UTF8Bytes randomString(Random random, int length) {
        final byte[] bytes = new byte[length];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) ('a' + random.nextInt(26));
        }
        return new XContentString.UTF8Bytes(bytes);
    }
}
