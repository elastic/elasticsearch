/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.fielddata;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.index.fielddata.KeyFilteredSortingArrayOrderBinaryDocValues;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.fielddata.SortingArrayOrderBinaryDocValues;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField.ArrayOrderInlineNull;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField.KeyedArrayOrderInlineNull;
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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Decodes array order blobs from memory with {@link KeyFilteredSortingArrayOrderBinaryDocValues} ({@code allKeys} and {@code forKey})
 * and {@link SortingArrayOrderBinaryDocValues}, to compare how they size their scratch space.
 * <p>
 * {@code decodeWarm} decodes with one reader for the whole run. {@code decodeNewReaderEvery64Docs} creates a new reader every 64
 * documents. Both report nanoseconds per document. With {@code -prof gc}, {@code gc.alloc.rate.norm} is the bytes allocated per
 * document.
 * <p>
 * To compare a change with {@code main}, run the same command on two checkouts: {@code main} with only this benchmark added, and the
 * change. Run them alternately (main, change, main, change) so that drift in machine load affects both sides. This is the command used
 * for the numbers in the pull request. It runs 60 benchmarks and takes about 35 minutes per run:
 * <pre>
 * ./gradlew -p benchmarks run --args 'ArrayOrderScratchBenchmark -f 2 -wi 3 -w 2s -i 5 -r 2s -prof gc -rf json -rff results.json'
 * </pre>
 * Use {@code -p} to run a subset, for example the wide object read through {@code forKey}:
 * <pre>
 * ./gradlew -p benchmarks run --args 'ArrayOrderScratchBenchmark -p reader=keyedOneKey -p slots=50,1000 -p keyCount=5,300 -prof gc'
 * </pre>
 * {@code -lp} lists the parameters without running anything:
 * <pre>
 * ./gradlew -p benchmarks run --args 'ArrayOrderScratchBenchmark -lp'
 * </pre>
 * The parameters are {@code reader} ({@code keyedAllKeys}, {@code keyedOneKey}, {@code generic}), {@code slots} per document,
 * {@code nullPercent}, {@code keyCount} (ignored by {@code generic}) and {@code seed}.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(1)
@Threads(1)
@Warmup(iterations = 3)
@Measurement(iterations = 5)
public class ArrayOrderScratchBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    private static final int DOCS = 1024;
    private static final int NEW_READER_EVERY_DOCS = 64;
    private static final int VALUE_POOL = 16;
    private static final int VALUE_LENGTH = 24;
    private static final String KEYED_ALL_KEYS = "keyedAllKeys";
    private static final String KEYED_ONE_KEY = "keyedOneKey";
    private static final String GENERIC = "generic";
    private static final int TARGET_KEY = 0;

    @Param({ KEYED_ALL_KEYS, KEYED_ONE_KEY, GENERIC })
    public String reader;

    @Param({ "1", "2", "10", "50", "1000" })
    public int slots;

    @Param({ "0", "90" })
    public int nullPercent;

    @Param("5")
    public int keyCount;

    @Param("42")
    public long seed;

    private Data data;
    private SortableBinaryDocValues warmReader;

    @Setup(Level.Trial)
    public void setup() {
        data = Data.generate(isKeyed(reader), slots, nullPercent, keyCount, seed);
        warmReader = newReader(reader, data);
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void decodeWarm(Blackhole bh) throws IOException {
        bh.consume(decode(warmReader, 0, DOCS));
    }

    @Benchmark
    @OperationsPerInvocation(DOCS)
    public void decodeNewReaderEvery64Docs(Blackhole bh) throws IOException {
        long checksum = 0;
        for (int from = 0; from < DOCS; from += NEW_READER_EVERY_DOCS) {
            checksum += decode(newReader(reader, data), from, from + NEW_READER_EVERY_DOCS);
        }
        bh.consume(checksum);
    }

    private static long decode(SortableBinaryDocValues values, int from, int to) throws IOException {
        long checksum = 0;
        for (int doc = from; doc < to; doc++) {
            if (values.advanceExact(doc)) {
                final int count = values.docValueCount();
                for (int i = 0; i < count; i++) {
                    final BytesRef value = values.nextValue();
                    checksum += value.length + value.bytes[value.offset];
                }
            }
        }
        return checksum;
    }

    private static boolean isKeyed(String reader) {
        return GENERIC.equals(reader) == false;
    }

    private static SortableBinaryDocValues newReader(String reader, Data data) {
        return switch (reader) {
            case KEYED_ALL_KEYS -> KeyFilteredSortingArrayOrderBinaryDocValues.allKeys(data.blobs, data.counts);
            case KEYED_ONE_KEY -> KeyFilteredSortingArrayOrderBinaryDocValues.forKey(
                data.blobs,
                data.counts,
                new BytesRef(data.keyNames[TARGET_KEY])
            );
            case GENERIC -> new SortingArrayOrderBinaryDocValues(data.blobs, data.counts);
            default -> throw new IllegalArgumentException("unknown reader [" + reader + "]");
        };
    }

    private static final class Data {
        private final String[] keyNames;
        private final String[] pool = new String[VALUE_POOL];
        private final Blobs blobs;
        private final Counts counts;

        private Data(int keyCount, BytesRef[] blobValues, long[] countValues) {
            keyNames = new String[keyCount];
            for (int i = 0; i < keyCount; i++) {
                keyNames[i] = "k" + i;
            }
            blobs = new Blobs(blobValues);
            counts = new Counts(countValues);
        }

        static Data generate(boolean keyed, int slots, int nullPercent, int keyCount, long seed) {
            if (slots < 1 || keyCount < 1 || nullPercent < 0 || nullPercent > 100) {
                throw new IllegalArgumentException(
                    "invalid shape slots=" + slots + " nullPercent=" + nullPercent + " keyCount=" + keyCount
                );
            }
            final Random random = new Random(seed);
            final BytesRef[] blobValues = new BytesRef[DOCS];
            final long[] countValues = new long[DOCS];
            final Data data = new Data(keyCount, blobValues, countValues);
            for (int i = 0; i < VALUE_POOL; i++) {
                final StringBuilder value = new StringBuilder();
                for (int c = 0; c < VALUE_LENGTH; c++) {
                    value.append((char) ('a' + random.nextInt(26)));
                }
                data.pool[i] = value.toString();
            }
            for (int doc = 0; doc < DOCS; doc++) {
                final BytesRefBuilder blob = new BytesRefBuilder();
                int pos = 0;
                int nonNull = 0;
                int lastValueId = -1;
                for (int slot = 0; slot < slots; slot++) {
                    final int keyId = random.nextInt(keyCount);
                    final int valueId = random.nextInt(100) < nullPercent ? -1 : random.nextInt(VALUE_POOL);
                    final BytesRef value = valueId < 0 ? null : new BytesRef(data.pool[valueId]);
                    if (valueId >= 0) {
                        nonNull++;
                        lastValueId = valueId;
                    }
                    if (keyed) {
                        pos = KeyedArrayOrderInlineNull.appendSlot(blob, pos, new BytesRef(data.keyNames[keyId] + "\0"), value);
                    } else {
                        pos = ArrayOrderInlineNull.appendSlot(blob, pos, value);
                    }
                }
                blob.setLength(pos);
                // NOTE: the generic format writes no binary value when every slot is null and stores a lone value raw, without a prefix.
                if (keyed || (nonNull > 0 && slots > 1)) {
                    blobValues[doc] = BytesRef.deepCopyOf(blob.get());
                } else if (nonNull == 1) {
                    blobValues[doc] = new BytesRef(data.pool[lastValueId]);
                }
                countValues[doc] = slots;
            }
            return data;
        }
    }

    private static final class Blobs extends BinaryDocValues {
        private final BytesRef[] blobs;
        private int doc = -1;

        Blobs(BytesRef[] blobs) {
            this.blobs = blobs;
        }

        @Override
        public boolean advanceExact(int target) {
            doc = target;
            return blobs[target] != null;
        }

        @Override
        public BytesRef binaryValue() {
            return blobs[doc];
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int advance(int target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long cost() {
            return blobs.length;
        }
    }

    private static final class Counts extends NumericDocValues {
        private final long[] counts;
        private int doc = -1;

        Counts(long[] counts) {
            this.counts = counts;
        }

        @Override
        public boolean advanceExact(int target) {
            doc = target;
            return true;
        }

        @Override
        public long longValue() {
            return counts[doc];
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int advance(int target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long cost() {
            return counts.length;
        }
    }
}
