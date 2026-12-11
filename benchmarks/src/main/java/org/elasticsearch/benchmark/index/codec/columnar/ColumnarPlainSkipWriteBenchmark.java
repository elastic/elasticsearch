/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.columnar.string.AdaptivePlainSkip;
import org.elasticsearch.columnar.string.SkipEligibility;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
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
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Writes one plain segment, to separate the cost of collecting chunk bounds from the cost of deciding whether to keep
 * them. {@code COLLECT} collects the bounds and decides from one sampled value, which is close to no decision at all.
 * {@code COLLECT_AND_DECIDE} is the default.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector" })
@Threads(1)
@Warmup(iterations = 3, time = 3)
@Measurement(iterations = 5, time = 3)
public class ColumnarPlainSkipWriteBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    public enum Arm {
        OFF,
        COLLECT,
        COLLECT_AND_DECIDE
    }

    /** {@code LONG_PREFIX} makes every comparison of two bounds read more than 256 bytes. */
    public enum Values {
        SHORT(""),
        LONG_PREFIX("p".repeat(300));

        private final String prefix;

        Values(String prefix) {
            this.prefix = prefix;
        }
    }

    @Param({ "OFF", "COLLECT", "COLLECT_AND_DECIDE" })
    Arm arm;

    @Param({ "SHORT", "LONG_PREFIX" })
    Values values;

    @Param({ "SMALL_32K_128", "DEFAULT_512K_16384" })
    PlainSkipChunks chunks;

    @Param({ "400000" })
    int numDocs;

    private BytesRef[] column;

    @Setup(Level.Trial)
    public void setup() {
        final Random random = new Random(42);
        column = new BytesRef[numDocs];
        for (int doc = 0; doc < numDocs; doc++) {
            final int group = Math.floorMod(doc / 20_000 * 7919, 50_000);
            column[doc] = new BytesRef(values.prefix + String.format(Locale.ROOT, "%05d", group + random.nextInt(8)));
        }
    }

    AdaptivePlainSkip skip() {
        final SkipEligibility defaults = SkipEligibility.DEFAULT;
        return switch (arm) {
            case OFF -> AdaptivePlainSkip.of(false);
            case COLLECT -> AdaptivePlainSkip.DEFAULT.withEligibility(
                new SkipEligibility(
                    1,
                    defaults.minEntriesToKeep(),
                    defaults.maxScoreToKeep(),
                    defaults.minEntriesToReject(),
                    defaults.minScoreToReject()
                )
            );
            case COLLECT_AND_DECIDE -> AdaptivePlainSkip.DEFAULT;
        };
    }

    @Benchmark
    public long write() throws IOException {
        try (Directory directory = new ByteBuffersDirectory()) {
            chunks.write(directory, column, skip());
            long bytes = 0;
            for (String file : directory.listAll()) {
                bytes += directory.fileLength(file);
            }
            return bytes;
        }
    }
}
