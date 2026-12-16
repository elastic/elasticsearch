/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.columnar.string.AdaptivePlainSkip;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.StringColumnReader;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.NavigableSet;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Queries on a plain column where the share of chunks that the chunk bounds can rule out is set by the query.
 *
 * <p>The column holds {@value #GROUPS} groups of {@value #GROUP_DOCS} documents, in random order. Every value of a group
 * starts with the number of the group, and a group fills whole chunks. A query that asks for values of
 * {@code keptPercent} of the groups can rule out every chunk of the others, and no chunk of the groups it asks for.
 * The terms are taken from the middle of each kept group, so that the bounds of each of its chunks contain one.
 *
 * <p>It compares the same column written with and without bounds ({@code bounds}). With {@code keptPercent} 100 the
 * bounds rule out nothing, which {@code PlainSkipPruningBenchmarkTests} checks for every query and chunk size, so the
 * difference is what a query pays for bounds that do not help. {@link #count} times the
 * whole query and {@link #firstMatch} the work before the first match.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgsPrepend = { "--add-modules=jdk.incubator.vector" })
@Threads(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class ColumnarPlainSkipPruningBenchmark {

    static final int GROUPS = 64;
    static final int GROUP_DOCS = 16384;

    static {
        BenchmarkLogging.configure();
    }

    @Param({ "true", "false" })
    boolean bounds;

    @Param({ "SMALL_32K_128", "MEDIUM_128K_4096", "DEFAULT_512K_16384" })
    PlainSkipChunks chunks;

    /** The share of the groups the query asks for. The bounds can rule out the chunks of the rest. */
    @Param({ "100", "95", "75", "50", "5" })
    int keptPercent;

    /** {@code PREFIX} can ask for 100, 50 or 5 percent only. */
    @Param({ "TERMS_64", "TERMS_512", "RANGE" })
    String query;

    private Path path;
    private Directory directory;
    private DirectoryReader directoryReader;
    private StringFormat.Column column;
    StringColumnReader reader;

    NavigableSet<BytesRef> terms;
    Set<BytesRef> membership;
    private BytesRef lower;
    private BytesRef upper;
    private BytesRef prefix;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        final Random random = new Random(42);
        final List<Integer> order = new ArrayList<>();
        for (int group = 0; group < GROUPS; group++) {
            order.add(group);
        }
        Collections.shuffle(order, random);
        final BytesRef[] values = new BytesRef[GROUPS * GROUP_DOCS];
        final BytesRef[][] byGroup = new BytesRef[GROUPS][GROUP_DOCS];
        for (int doc = 0; doc < values.length; doc++) {
            final int group = order.get(doc / GROUP_DOCS);
            values[doc] = new BytesRef(name(group) + String.format(Locale.ROOT, "-%09d", random.nextInt(1_000_000_000)));
            byGroup[group][doc % GROUP_DOCS] = values[doc];
        }
        buildQuery(byGroup, random);

        path = Files.createTempDirectory("columnar-plain-skip-usage");
        directory = new MMapDirectory(path);
        chunks.write(directory, values, AdaptivePlainSkip.of(bounds));
        column = StringFormat.COLUMNAR_PLAIN_ADAPTIVE.open(directory, values.length, 1024);
        directoryReader = DirectoryReader.open(directory);
        reader = ((ColumnarStringBinaryDocValues) directoryReader.leaves().get(0).reader().getBinaryDocValues(StringFormat.FIELD)).reader();
    }

    /** The number of a group in binary, so that a prefix can name a half or a thirty-second of them. */
    private static String name(int group) {
        return "k" + Integer.toBinaryString(GROUPS + group).substring(1);
    }

    /**
     * {@code count} terms spread over the first {@code kept} groups, each at the middle of its share of the group's
     * values in order. A chunk of a kept group holds values from across the group, so its bounds contain one of
     * the terms of its group and no chunk of a kept group can be ruled out.
     */
    static NavigableSet<BytesRef> termsOfKeptGroups(BytesRef[][] byGroup, int count, int kept) {
        final NavigableSet<BytesRef> terms = new TreeSet<>();
        for (int group = 0; group < kept; group++) {
            final int share = count / kept + (group < count % kept ? 1 : 0);
            final BytesRef[] ordered = byGroup[group].clone();
            Arrays.sort(ordered);
            for (int i = 0; i < share; i++) {
                terms.add(ordered[(int) ((2L * i + 1) * ordered.length / (2L * share))]);
            }
        }
        return terms;
    }

    private void buildQuery(BytesRef[][] byGroup, Random random) {
        final int kept = Math.max(1, Math.round(GROUPS * keptPercent / 100f));
        switch (query) {
            case "TERMS_64", "TERMS_512" -> {
                terms = termsOfKeptGroups(byGroup, Integer.parseInt(query.substring("TERMS_".length())), kept);
                membership = Set.copyOf(terms);
            }
            case "RANGE" -> {
                lower = new BytesRef(name(0));
                upper = new BytesRef(name(kept - 1) + "~");
            }
            case "PREFIX" -> prefix = new BytesRef(switch (keptPercent) {
                case 100 -> "k";
                case 50 -> "k0";
                case 5 -> "k00000";
                default -> throw new IllegalArgumentException("PREFIX supports keptPercent 100, 50 and 5, got " + keptPercent);
            });
            default -> throw new IllegalArgumentException("unknown query " + query);
        }
    }

    /** The whole query, the way a search runs it. */
    @Benchmark
    public long count() throws IOException {
        if (terms != null) {
            return column.queryTerms(terms);
        }
        return prefix != null ? column.queryPrefix(prefix) : column.queryRange(lower, upper);
    }

    /** Building the iterator and finding the first match, which holds the work done before any result. */
    @Benchmark
    public int firstMatch() throws IOException {
        return matches().nextDoc();
    }

    /** The documents the query asks the reader for, before any of them is read. */
    DocIdSetIterator matches() throws IOException {
        if (terms != null) {
            return reader.matchAnyOf(terms, membership);
        }
        return prefix != null ? reader.matchPrefix(prefix) : reader.matchRange(lower, true, upper, true);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        directoryReader.close();
        column.close();
        directory.close();
        try (Stream<Path> files = Files.walk(path)) {
            files.sorted(Comparator.reverseOrder()).forEach(file -> {
                try {
                    Files.deleteIfExists(file);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }
}
