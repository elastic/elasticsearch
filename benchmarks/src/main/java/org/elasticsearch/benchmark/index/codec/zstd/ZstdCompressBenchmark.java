/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.zstd;

import org.elasticsearch.zstd.Zstd;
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
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Compares level 1, level 1 with full reach, and level 3 on inputs of one size.
 * The compression ratio of each setup is printed once at setup.
 *
 * <p>By default the input repeats random blocks 1MB apart. Pass {@code -p dataFile=/path} to cut the inputs from a file.
 */
@Fork(value = 1, jvmArgsPrepend = { "--enable-native-access=ALL-UNNAMED" })
@Warmup(iterations = 3, time = 3)
@Measurement(iterations = 5, time = 3)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Benchmark)
public class ZstdCompressBenchmark {

    private static final int NUM_INPUTS = 8;

    @Param({ "LEVEL_1", "FULL_REACH", "LEVEL_3" })
    String method;

    @Param({ "262144", "1048576", "4194304", "8388608" })
    int size;

    @Param({ "" })
    String dataFile;

    private final Zstd zstd = Zstd.instance();
    private byte[][] inputs;
    private byte[] dst;
    private int next;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        byte[] source = dataFile.isEmpty() ? repeats() : Files.readAllBytes(Path.of(dataFile));
        if (source.length < size) {
            throw new IllegalArgumentException("dataFile too small: " + source.length + " < size " + size);
        }
        inputs = new byte[NUM_INPUTS][];
        long step = Math.max(1, (source.length - size) / NUM_INPUTS);
        for (int i = 0; i < NUM_INPUTS; i++) {
            int from = (int) Math.min(i * step, source.length - size);
            inputs[i] = new byte[size];
            System.arraycopy(source, from, inputs[i], 0, size);
        }
        dst = new byte[zstd.compressBound(size)];
        long compressed = 0;
        for (byte[] input : inputs) {
            compressed += compress(input);
        }
        System.out.printf("ratio method=%s size=%d data=%s: %.2fx%n", method, size, dataFile, (double) NUM_INPUTS * size / compressed);
    }

    /** Random 64KB blocks, each repeated 1MB later. */
    private byte[] repeats() {
        Random random = new Random(42);
        byte[] data = new byte[8 * 1024 * 1024 + NUM_INPUTS * 1024 * 1024];
        byte[] block = new byte[64 * 1024];
        for (int pos = 0; pos < data.length; pos += 2 * 1024 * 1024) {
            for (int b = 0; b < 1024 * 1024 && pos + b < data.length; b += block.length) {
                random.nextBytes(block);
                int len = Math.min(block.length, data.length - pos - b);
                System.arraycopy(block, 0, data, pos + b, len);
                int copyAt = pos + 1024 * 1024 + b;
                if (copyAt < data.length) {
                    System.arraycopy(block, 0, data, copyAt, Math.min(len, data.length - copyAt));
                }
            }
        }
        return data;
    }

    /** Compresses one input; throughput in bytes is ops/s times {@code size}. */
    @Benchmark
    public int compress() {
        byte[] input = inputs[next];
        next = (next + 1) % NUM_INPUTS;
        return compress(input);
    }

    private int compress(byte[] input) {
        return switch (method) {
            case "LEVEL_1" -> zstd.compress(dst, 0, dst.length, input, 0, input.length, 1);
            case "FULL_REACH" -> zstd.compressWithFullReach(dst, 0, dst.length, input, 0, input.length);
            case "LEVEL_3" -> zstd.compress(dst, 0, dst.length, input, 0, input.length, 3);
            default -> throw new IllegalArgumentException("unknown method [" + method + "]");
        };
    }
}
