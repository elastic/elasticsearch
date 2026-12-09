/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import com.github.luben.zstd.ZstdOutputStream;

import org.apache.commons.compress.compressors.bzip2.BZip2CompressorOutputStream;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.SuppressForbidden;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;

/**
 * Build-time generator for the compressed ({@code .gz}, {@code .zst}, {@code .zstd}, {@code .bz2}, {@code .bz})
 * variants of the text fixtures ({@code .csv}, {@code .ndjson}, {@code .tsv}) under {@code iceberg-fixtures/}.
 * <p>
 * Usage: {@code <output-root> <input-root>...}. Each input root is expected to contain an {@code iceberg-fixtures}
 * directory; the variants are written to the same relative path under the output root.
 * <p>
 * Generating the variants in Gradle, rather than in the test JVM, keeps the test resource directory read-only at
 * test time. Several test tasks of one project share that directory and run in parallel, and a variant rewritten by
 * one task while another task's cluster reads it fails that read with {@code external_object_changed_exception}.
 * <p>
 * Keep the codecs in line with {@code FixtureUtils#compress}, which builds the same variants in memory for the
 * object-store fixtures.
 */
public final class CompressedFixtureGenerator {

    static final List<String> COMPRESSED_EXTENSIONS = List.of(".gz", ".zst", ".zstd", ".bz2", ".bz");
    private static final String FIXTURES_DIR = "iceberg-fixtures";

    private CompressedFixtureGenerator() {}

    @SuppressForbidden(reason = "main method for Gradle JavaExec task needs Path.of")
    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            throw new IllegalArgumentException("Usage: CompressedFixtureGenerator <output-root> <input-root>...");
        }
        Path outputRoot = Path.of(args[0]).resolve(FIXTURES_DIR);
        // Drop variants of fixtures that were removed or renamed since the last run.
        IOUtils.rm(outputRoot);
        for (int i = 1; i < args.length; i++) {
            Path inputRoot = Path.of(args[i]).resolve(FIXTURES_DIR);
            if (Files.isDirectory(inputRoot) == false) {
                throw new IllegalArgumentException("Input root has no [" + FIXTURES_DIR + "] directory: " + args[i]);
            }
            generate(inputRoot, outputRoot);
        }
    }

    private static void generate(Path inputRoot, Path outputRoot) throws IOException {
        List<Path> sources;
        try (Stream<Path> files = Files.walk(inputRoot)) {
            sources = files.filter(Files::isRegularFile).filter(CompressedFixtureGenerator::isTextFixture).toList();
        }
        for (Path source : sources) {
            byte[] content = Files.readAllBytes(source);
            Path target = outputRoot.resolve(inputRoot.relativize(source).toString());
            Files.createDirectories(target.getParent());
            for (String suffix : COMPRESSED_EXTENSIONS) {
                Files.write(target.resolveSibling(target.getFileName() + suffix), compress(content, suffix));
            }
        }
    }

    private static boolean isTextFixture(Path file) {
        String name = file.getFileName().toString();
        return name.endsWith(".csv") || name.endsWith(".ndjson") || name.endsWith(".tsv");
    }

    private static byte[] compress(byte[] input, String suffix) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (OutputStream out = switch (suffix) {
            case ".gz" -> new GZIPOutputStream(bytes);
            case ".zst", ".zstd" -> new ZstdOutputStream(bytes);
            case ".bz2", ".bz" -> new BZip2CompressorOutputStream(bytes);
            default -> throw new IllegalArgumentException("Unknown compression: " + suffix);
        }) {
            out.write(input);
        }
        return bytes.toByteArray();
    }
}
